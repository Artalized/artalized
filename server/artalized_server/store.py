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

import hashlib
import json
import logging
import secrets
import sqlite3
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from artalized_pipeline.generated_packs import forget_generated_packs_for_runs
from artalized_pipeline.history_blobs import (
    blob_root_for,
    blob_variable_scope,
    ensure_blob_refs_table,
    record_blob_reference,
    store_if_large,
    variable_ref_owner,
)
from artalized_pipeline.history_blobs import load as load_blob
from artalized_pipeline.history_config import load_history_settings_or_defaults

from .access import DEFAULT_ACCESS, AccessLevel
from .accounts import (
    MAX_WAITING_REQUESTS,
    REQUEST_LIFETIME,
    AccountAccess,
    AccountRequest,
    normalized_email,
)
from .capabilities import NO_PACK, Capability, PackSandboxCapability
from .pack_resolution import AUTHORED_PACK_NAMESPACE_SEGMENTS, pack_address
from .run_monitor import canonicalize_timestamp, canonicalize_timestamp_text
from .shared_connection import SharedConnectionStore, serialised_read
from .state import (
    AddonGrantRow,
    AddonIdentityRow,
    AllowlistEntryRow,
    AuditEvent,
    ChatMessage,
    Draft,
    DraftType,
    HitLItem,
    HitLStatus,
    NodeMessage,
    PackCapabilityGrantRow,
    PipelineRecord,
    PipelineStatus,
    Project,
    ProjectCollisionError,
    ThreadType,
    utcnow,
)

DEFAULT_DB_PATH = Path.home() / ".artalized" / "state.db"

# `PRAGMA user_version` markers retiring one-shot *data* migrations -- the ones
# that rewrite row values and therefore cannot re-derive a no-op condition from
# the schema the way the additive column migrations below do. Monotonic: a new
# data migration takes the next integer and gates on it, so an already-swept
# database is never re-scanned. Column migrations need no entry here.
_SCHEMA_VERSION_PACK_ADDRESS_MIGRATION = 1

# arch-003: how long a writer waits for the SQLite WAL lock before raising
# sqlite3.OperationalError ("database is locked"). Mirrors
# `pipeline/artalized_pipeline/state.py`'s cap -- the stdlib default (5s) is too tight once
# real per-branch fan-out concurrency ships multiple simultaneous
# write_output/set_variable calls against this same physical DB file.
_BUSY_TIMEOUT_SECONDS = 30.0

# arch-001: upper bound on the number of audit entries a single
# `list_audit_events` call returns. The audit trail is append-only and grows for
# the server's lifetime, so an uncapped read would load and serialize the whole
# table. The cap returns the most recent N matching events, keeping both the DB
# read and the wire response bounded as the trail grows.
_AUDIT_LIST_MAX_ENTRIES = 500


@dataclass(frozen=True)
class ProjectRemoval:
    """What a `delete_project` call actually removed.

    REQ-UI-076 AC-002: the removal reports what it cleared rather than a bare
    success, so the caller can state the outcome. `pipeline_ids` names every
    pipeline registration deleted with the project (retired rows included --
    they are registrations of that workspace too); `allowlist_entries` counts
    the participant grants revoked.
    """

    pipeline_ids: tuple[str, ...]
    allowlist_entries: int


@dataclass(frozen=True)
class AuditEventPage:
    """A bounded page of audit events plus the total number that matched.

    arch-003: the list read caps at ``limit`` most-recent events so it stays
    bounded, but a bare capped list silently hides older matches. ``events``
    holds at most ``limit`` entries (most-recent, ascending); ``total`` is the
    full count of matching events regardless of the cap; ``truncated`` is true
    when the cap dropped older matches, so a caller can signal that the view is
    incomplete rather than mislead an auditor into thinking it is the whole set.
    """

    events: list["AuditEvent"]
    total: int
    limit: int

    @property
    def truncated(self) -> bool:
        return self.total > self.limit


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS pipelines (
    id TEXT PRIMARY KEY,
    workspace_path TEXT NOT NULL,
    pipeline_config TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'registered',
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    last_error TEXT,
    pid INTEGER,
    scheduled_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    registrant_subject TEXT,
    registrant_email TEXT,
    registrant_via_localhost INTEGER NOT NULL DEFAULT 0,
    quarantined INTEGER NOT NULL DEFAULT 0,
    retired INTEGER NOT NULL DEFAULT 0,
    pack TEXT,
    retired_message TEXT
);

CREATE TABLE IF NOT EXISTS hitl_items (
    id TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    response TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    run_id TEXT,
    node_run_id TEXT,
    node_label TEXT,
    turn_index INTEGER NOT NULL DEFAULT 0,
    content_blocks TEXT,
    reprompt INTEGER NOT NULL DEFAULT 0,
    recommended TEXT,
    recommended_reason TEXT,
    answered_by TEXT,
    FOREIGN KEY (pipeline_id) REFERENCES pipelines(id)
);

CREATE TABLE IF NOT EXISTS projects (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    workspace_path TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    owner_id TEXT,
    ignore_mode TEXT NOT NULL DEFAULT 'tracked',
    config_root TEXT
);

CREATE TABLE IF NOT EXISTS node_messages (
    id TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    node_label TEXT NOT NULL,
    thread_type TEXT NOT NULL CHECK(thread_type = 'agent'),
    author_id TEXT NOT NULL,
    content TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (pipeline_id) REFERENCES pipelines(id)
);

CREATE INDEX IF NOT EXISTS idx_node_messages_lookup
    ON node_messages (pipeline_id, node_label, thread_type);

CREATE TABLE IF NOT EXISTS audit_events (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    caller_identity TEXT,
    client_kind TEXT NOT NULL,
    source_endpoint TEXT,
    code TEXT,
    node_id TEXT,
    requested_resource TEXT,
    reason TEXT
);

CREATE INDEX IF NOT EXISTS idx_audit_events_timestamp
    ON audit_events (timestamp);

CREATE TABLE IF NOT EXISTS node_run_drafts (
    node_run_id TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    draft_type TEXT NOT NULL CHECK(draft_type IN ('variables', 'file', 'json_blob')),
    payload TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS allowlist_entries (
    project_id TEXT NOT NULL,
    email TEXT NOT NULL,
    subject TEXT,
    access TEXT NOT NULL DEFAULT 'read-only',
    added_at TEXT NOT NULL,
    PRIMARY KEY (project_id, email)
);

CREATE TABLE IF NOT EXISTS workspace_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    multi_user_write INTEGER NOT NULL DEFAULT 0
);

-- The owner's decisions on who may sign in to this server, in lower case. An account
-- without a row is decided by `allowed_accounts` in server.json.
CREATE TABLE IF NOT EXISTS account_access (
    email TEXT PRIMARY KEY,
    access TEXT NOT NULL CHECK(access IN ('allowed', 'removed')),
    changed_at TEXT NOT NULL
);

-- Accounts that Google confirmed, that may not sign in, and that tried to. The owner decides
-- with a row in `account_access`, which ends the request, or ignores it. An ignored request
-- stays here, so that another attempt does not bring it back.
CREATE TABLE IF NOT EXISTS account_requests (
    email TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK(state IN ('waiting', 'ignored')),
    first_requested_at TEXT NOT NULL,
    last_requested_at TEXT NOT NULL,
    attempts INTEGER NOT NULL
);

-- Governed add-on access. `addon_identities` is the add-on identity namespace --
-- membership is what makes a connection an add-on, and a row stays here after
-- withdrawal (marked by `withdrawn_at`) so a withdrawn add-on can never present
-- itself as an ordinary first-party account. `addon_grants` is the single source
-- of truth for what each add-on may do. Both live here, next to
-- `allowlist_entries`, so authorization state has exactly one home and is
-- administered as data.
CREATE TABLE IF NOT EXISTS addon_identities (
    identity TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    added_at TEXT NOT NULL,
    withdrawn_at TEXT,
    publisher_id TEXT,
    publisher_name TEXT
);

CREATE TABLE IF NOT EXISTS addon_grants (
    identity TEXT NOT NULL,
    capability TEXT NOT NULL,
    scope TEXT NOT NULL,
    granted_at TEXT NOT NULL,
    pack TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (identity, capability, scope, pack)
);

CREATE INDEX IF NOT EXISTS idx_addon_grants_identity
    ON addon_grants (identity);

-- REQ-PLATFORM-013 / REQ-PIPELINE-033: run-scoped variable store. Mirrors
-- `pipeline/artalized_pipeline/state.py::run_variables` (the "two-writer convention" for
-- tables shared across the pipeline engine and server on one physical DB
-- file — see e.g. `node_runs` between `pipeline/artalized_pipeline/identity.py` and
-- `server/artalized_server/run_monitor.py`). The Artalized MCP server (this module's
-- consumer) reads/writes it directly so `read_input`/`write_output` work
-- regardless of which process created the table first.
CREATE TABLE IF NOT EXISTS run_variables (
    run_id     TEXT NOT NULL,
    scope      TEXT NOT NULL,
    key        TEXT NOT NULL,
    value      TEXT NOT NULL,
    type       TEXT NOT NULL,
    written_at TEXT NOT NULL,
    PRIMARY KEY (run_id, scope, key)
);

"""

# REQ-PLATFORM-013 AC-005: per-value size cap on the JSON-encoded value
# (1 MB). Mirrors `pipeline/artalized_pipeline/state.py`'s cap.
_MAX_VARIABLE_VALUE_BYTES = 1_048_576


def _like_prefix_pattern(prefix: str) -> str:
    """Build a SQL ``LIKE`` pattern that matches *prefix* literally, as a prefix.

    bug-025: mirrors ``pipeline/artalized_pipeline/state.py::_like_prefix_pattern`` -- REQ-
    PLATFORM-013 AC-002 specifies ``list_variables(run_id, scope_prefix)``,
    prefix enumeration rather than an exact-scope lookup. ``%`` and ``_`` are
    meaningful to SQLite's ``LIKE`` operator, so they are escaped with ``\\``
    (the escape character declared via ``ESCAPE '\\'`` at the call site)
    before appending the trailing ``%`` wildcard.
    """
    escaped = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"{escaped}%"


class VariableSizeError(Exception):
    """Raised when a `run_variables` value exceeds the 1 MB cap (REQ-PLATFORM-013 AC-005)."""

    def __init__(self, run_id: str, scope: str, key: str, observed_size: int) -> None:
        self.run_id = run_id
        self.scope = scope
        self.key = key
        self.observed_size = observed_size
        super().__init__(
            f"variable '{scope}.{key}' for run '{run_id}' is {observed_size} bytes, "
            f"exceeding the {_MAX_VARIABLE_VALUE_BYTES}-byte cap"
        )

    def envelope(self) -> dict:
        return {
            "code": "variable_value_too_large",
            "run_id": self.run_id,
            "scope": self.scope,
            "key": self.key,
            "observed_size": self.observed_size,
        }


class SQLiteStateStore(SharedConnectionStore):
    _not_open_message = "Store is not open — call open() first"

    def __init__(
        self, db_path: Path = DEFAULT_DB_PATH, blob_threshold_bytes: int | None = None
    ) -> None:
        super().__init__()
        self._db_path = db_path
        self._blob_root = blob_root_for(db_path)
        self._blob_threshold_bytes = (
            blob_threshold_bytes
            if blob_threshold_bytes is not None
            else load_history_settings_or_defaults().blob_threshold_bytes
        )
        # Bumped by every mutation of the add-on registry. The API memoizes each
        # connection's add-on classification against this counter, so admitting
        # or withdrawing an identity re-classifies its already-open sessions
        # instead of taking effect only on the next connect. Keeping the
        # counter on the store means any caller that mutates the registry
        # invalidates the memo, not only the WebSocket handlers.
        self._addon_registry_generation: int = 0
        # Bumped by every mutation of the add-on *grant* table. The API memoizes
        # each identity's grant set against this counter so the egress filter no
        # longer issues a SQLite read per pushed event, which put four
        # serialized queries on the streaming hot path. The counter
        # lives on the store for the same reason the registry counter does: the
        # store remains the single source of truth for authorization state and
        # any caller that mutates a grant invalidates the memo.
        self._addon_grant_generation: int = 0
        # Bumped by every mutation of the pack-capability grant table
        # (REQ-SECURITY-004). Server-side callers may memoize a pack's granted
        # capabilities against this counter the same way `addon_grant_generation`
        # is used; the pipeline engine itself never uses it -- it reads
        # `pack_capability_grants` directly with a fresh `sqlite3` read on every
        # agent-node dispatch (the two-writer convention), so there is nothing
        # for it to memoize.
        self._pack_capability_grant_generation: int = 0
        # Bumped whenever the pipeline -> workspace -> project mapping changes.
        # The API memoizes each pipeline's resolved workspace scope against this
        # counter, so a re-registration that moves a pipeline to another
        # workspace cannot be hidden by a memo -- including by a resolution that
        # was already in flight when the move landed.
        self._workspace_mapping_generation: int = 0

    @property
    def addon_registry_generation(self) -> int:
        """Monotonic counter identifying the current add-on registry contents."""
        return self._addon_registry_generation

    @property
    def addon_grant_generation(self) -> int:
        """Monotonic counter identifying the current add-on grant contents.

        Every method that inserts or deletes a grant row bumps it, including
        ``unregister_addon_identity``, which deletes an identity's grants along
        with the identity. A memo keyed by this counter is therefore equivalent
        to a live read: it cannot survive the grant change it would hide.
        """
        return self._addon_grant_generation

    @property
    def pack_capability_grant_generation(self) -> int:
        """Monotonic counter identifying the current pack-capability grant contents."""
        return self._pack_capability_grant_generation

    @property
    def workspace_mapping_generation(self) -> int:
        """Monotonic counter identifying the current pipeline/project mapping.

        Bumped only when a write actually changes which workspace a pipeline
        lives in, or which project owns a workspace path -- never by an ordinary
        pipeline status transition, which would defeat the memo it guards. A
        resolver that reads this counter *before* its first await and stores it
        alongside the resolved scope cannot have its result outlive a concurrent
        move: the entry is keyed to a superseded generation and the next lookup
        re-resolves.
        """
        return self._workspace_mapping_generation

    def open(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            str(self._db_path),
            check_same_thread=False,
            timeout=_BUSY_TIMEOUT_SECONDS,
            # The API calls the store from many threads. With the statement cache, two threads
            # that run the same SQL share one prepared statement, which fails or returns the
            # row the other thread asked for.
            cached_statements=0,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA_SQL)
        ensure_blob_refs_table(self._conn)
        self._conn.commit()
        _migrate_pipelines(self._conn)
        _migrate_pack_pipeline_config_addresses(self._conn)
        _migrate_hitl_items(self._conn)
        _migrate_node_messages(self._conn)
        _migrate_audit_events(self._conn)
        _migrate_projects(self._conn)
        _migrate_node_run_drafts(self._conn)
        _migrate_chat_tables(self._conn)
        _migrate_allowlist_entries(self._conn)
        _migrate_workspace_settings(self._conn)
        _migrate_addon_tables(self._conn)
        _migrate_pack_capability_grants(self._conn)
        _migrate_generated_pack_reconciliations(self._conn)

    # ------------------------------------------------------------------
    # Variable store operations (REQ-PLATFORM-013, REQ-PIPELINE-033) --
    # mirrors pipeline/artalized_pipeline/state.py::SQLiteStateStore's accessors of the
    # same name against the same `run_variables` table (two-writer
    # convention: same physical DB file, independently-owned schema code).
    # ------------------------------------------------------------------

    def _stored_variable_value(self, scope: str, value: str) -> str:
        """Return *value*, or its blob reference for a large node input/output (REQ-SERVER-039)."""
        if not blob_variable_scope(scope):
            return value
        return store_if_large(self._blob_root, value, self._blob_threshold_bytes)

    def _resolved_variable_value(self, value: str) -> str:
        return load_blob(self._blob_root, value)

    def set_variable(self, run_id: str, scope: str, key: str, value: str, value_type: str) -> None:
        """Persist a run-scoped variable entry (UPSERT semantics)."""
        size = len(value.encode("utf-8"))
        if size > _MAX_VARIABLE_VALUE_BYTES:
            raise VariableSizeError(run_id, scope, key, size)
        value = self._stored_variable_value(scope, value)
        with self._writing() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO run_variables
                    (run_id, scope, key, value, type, written_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (run_id, scope, key, value, value_type, utcnow()),
            )
            record_blob_reference(conn, variable_ref_owner(run_id), f"{scope}/{key}", value)

    def set_variables(self, run_id: str, scope: str, entries: list[tuple[str, str, str]]) -> None:
        """Persist several `(key, value, value_type)` entries atomically.

        Every size cap is checked before the first row is written and the rows
        commit together, so a failing entry leaves none of the batch persisted.
        """
        for key, value, _ in entries:
            size = len(value.encode("utf-8"))
            if size > _MAX_VARIABLE_VALUE_BYTES:
                raise VariableSizeError(run_id, scope, key, size)
        with self._writing() as conn:
            now = utcnow()
            stored_rows = [
                (key, self._stored_variable_value(scope, value), value_type)
                for key, value, value_type in entries
            ]
            conn.executemany(
                """
                INSERT OR REPLACE INTO run_variables
                    (run_id, scope, key, value, type, written_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (run_id, scope, key, stored, value_type, now)
                    for key, stored, value_type in stored_rows
                ],
            )
            for key, stored, _value_type in stored_rows:
                record_blob_reference(conn, variable_ref_owner(run_id), f"{scope}/{key}", stored)

    @serialised_read
    def get_variable(self, run_id: str, scope: str, key: str) -> str | None:
        """Read a previously-written run-scoped variable, or `None` if absent."""
        conn = self._require_open()
        row = conn.execute(
            "SELECT value FROM run_variables WHERE run_id = ? AND scope = ? AND key = ?",
            (run_id, scope, key),
        ).fetchone()
        return self._resolved_variable_value(row[0]) if row else None

    @serialised_read
    def get_variable_type(self, run_id: str, scope: str, key: str) -> str | None:
        """Return the stored `type` label for a variable, or `None` if absent."""
        conn = self._require_open()
        row = conn.execute(
            "SELECT type FROM run_variables WHERE run_id = ? AND scope = ? AND key = ?",
            (run_id, scope, key),
        ).fetchone()
        return row[0] if row else None

    @serialised_read
    def list_variables(self, run_id: str, scope_prefix: str) -> dict[str, str]:
        """Return every `{key: value}` pair whose scope starts with *scope_prefix*."""
        conn = self._require_open()
        rows = conn.execute(
            "SELECT key, value FROM run_variables WHERE run_id = ? AND scope LIKE ? ESCAPE '\\'",
            (run_id, _like_prefix_pattern(scope_prefix)),
        ).fetchall()
        return {row[0]: self._resolved_variable_value(row[1]) for row in rows}

    @serialised_read
    def list_fan_out_branches(self, run_scope_id: str, definition_key: str) -> list[dict]:
        """Return the branch rows of every fan-out of a run, ordered (REQ-BUG-035).

        Reads the run's own scope and every called-pipeline scope
        (``<run>/...``) of the engine's instance-row table. A fan-out is
        recognised by the definition-hash variable the engine records under
        ``nodes.<fan-out key>.definition`` (key *definition_key*) once its items
        resolve, so an ordinary node's instance row is never returned. Each row
        carries ``node_id``, ``short_id``, ``instance_index``, ``output`` (the
        item), ``status`` and ``run_id`` (the variable scope).
        """
        conn = self._require_open()
        rows = conn.execute(
            """
            SELECT e.node_id, e.short_id, e.instance_index, e.output, e.status, e.run_id
              FROM engine_node_executions AS e
              JOIN run_variables AS v
                ON v.run_id = e.run_id
               AND v.scope = 'nodes.' || e.node_id || '.definition'
               AND v.key = ?
             WHERE e.run_id = ? OR e.run_id LIKE ? ESCAPE '\\'
             ORDER BY e.run_id, e.node_id, e.instance_index
            """,
            (definition_key, run_scope_id, _like_prefix_pattern(f"{run_scope_id}/")),
        ).fetchall()
        return [dict(row) for row in rows]

    def save_pipeline(self, record: PipelineRecord) -> None:
        with self._writing() as conn:
            # Compared before the write so the mapping generation is bumped only by
            # a write that genuinely moves the pipeline (or creates it). Every run
            # status transition also lands here, and bumping on those would
            # invalidate the scope memo continuously for no authorization reason.
            previous = conn.execute(
                "SELECT workspace_path FROM pipelines WHERE id = ?", (record.id,)
            ).fetchone()
            mapping_changed = (
                previous is None or previous["workspace_path"] != record.workspace_path
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO pipelines
                (id, workspace_path, pipeline_config, status, retry_count, max_retries,
                 last_error, pid, scheduled_at, created_at, updated_at,
                 registrant_subject, registrant_email, registrant_via_localhost, quarantined,
                 retired, pack, retired_message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.id,
                    record.workspace_path,
                    record.pipeline_config,
                    record.status.value,
                    record.retry_count,
                    record.max_retries,
                    record.last_error,
                    record.pid,
                    record.scheduled_at,
                    record.created_at,
                    record.updated_at,
                    record.registrant_subject,
                    record.registrant_email,
                    1 if record.registrant_via_localhost else 0,
                    1 if record.quarantined else 0,
                    1 if record.retired else 0,
                    record.pack,
                    record.retired_message,
                ),
            )
        if mapping_changed:
            self._workspace_mapping_generation += 1

    @serialised_read
    def get_pipeline(self, pipeline_id: str) -> PipelineRecord | None:
        conn = self._require_open()
        row = conn.execute("SELECT * FROM pipelines WHERE id = ?", (pipeline_id,)).fetchone()
        return _row_to_pipeline(row) if row else None

    @serialised_read
    def list_pipelines(self) -> list[PipelineRecord]:
        """List every live registration, newest first.

        Retired registrations are excluded here rather than at each call site so
        every consumer of the pipeline list -- the API, the scheduler sweep, the
        startup reconciliations -- agrees on what is registered. `get_pipeline`
        still resolves a retired row by id so its run history stays readable.
        """
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM pipelines WHERE retired = 0 ORDER BY created_at DESC"
        ).fetchall()
        return [_row_to_pipeline(r) for r in rows]

    @serialised_read
    def list_pipelines_by_workspace(self, workspace_path: str) -> list[PipelineRecord]:
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM pipelines WHERE workspace_path = ? AND retired = 0 "
            "ORDER BY created_at DESC",
            (workspace_path,),
        ).fetchall()
        return [_row_to_pipeline(r) for r in rows]

    @serialised_read
    def list_pipelines_by_config_prefix(
        self, workspace_path: str, config_prefix: str
    ) -> list[PipelineRecord]:
        """List every registration in *workspace_path* whose config sits under *config_prefix*.

        Retired rows are included: pack reconciliation needs to see them so a
        pipeline the pack ships again reclaims its original identity instead of
        being registered a second time under a fresh one.
        """
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM pipelines WHERE workspace_path = ? "
            "AND pipeline_config LIKE ? ESCAPE '\\' ORDER BY created_at DESC",
            (workspace_path, _like_prefix_pattern(config_prefix)),
        ).fetchall()
        return [_row_to_pipeline(r) for r in rows]

    def recover_orphaned_pipelines(self) -> int:
        """Transition non-terminal `pipelines.status` rows to `failed`.

        Mirror of `RunMonitorStore.recover_orphaned_runs` for the registry
        side of the dual-status pair. A previous server lifetime that died
        mid-run leaves `pipelines.status='running'` (or `retrying`) because
        neither the runner's terminal block nor the AC-008 startup sweep
        touched this table. Without this reconciliation the available-tile
        keeps reading "currently running" while the runs table — already
        rescued by recover_orphaned_runs — is empty (REQ-SERVER-017).

        Returns the number of pipelines transitioned. Callers stamp
        `last_error` themselves if they want a human-readable marker; we
        only converge `status` so the UI views agree.
        """
        with self._writing() as conn:
            now = utcnow()
            cursor = conn.execute(
                "UPDATE pipelines SET status = 'failed', updated_at = ?, "
                "last_error = COALESCE(last_error, 'server_restart'), pid = NULL "
                "WHERE status IN ('running', 'retrying')",
                (now,),
            )
        return cursor.rowcount

    def save_hitl_item(self, item: HitLItem) -> None:
        with self._writing() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO hitl_items
                (id, pipeline_id, content, status, response, created_at, updated_at,
                 run_id, node_run_id, node_label, turn_index, content_blocks, reprompt,
                 recommended, recommended_reason, answered_by)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item.id,
                    item.pipeline_id,
                    item.content,
                    item.status.value,
                    item.response,
                    item.created_at,
                    item.updated_at,
                    item.run_id,
                    item.node_run_id,
                    item.node_label,
                    item.turn_index,
                    json.dumps(item.content_blocks) if item.content_blocks is not None else None,
                    1 if item.reprompt else 0,
                    item.recommended,
                    item.recommended_reason,
                    item.answered_by,
                ),
            )

    @serialised_read
    def get_hitl_item(self, item_id: str) -> HitLItem | None:
        conn = self._require_open()
        row = conn.execute("SELECT * FROM hitl_items WHERE id = ?", (item_id,)).fetchone()
        return _row_to_hitl(row) if row else None

    @serialised_read
    def get_hitl_item_by_node_run(self, run_id: str, node_run_id: str) -> HitLItem | None:
        # Returns the latest (highest turn_index) item — the currently-open turn for this node-run.
        conn = self._require_open()
        row = conn.execute(
            "SELECT * FROM hitl_items WHERE run_id = ? AND node_run_id = ? ORDER BY turn_index DESC LIMIT 1",
            (run_id, node_run_id),
        ).fetchone()
        return _row_to_hitl(row) if row else None

    @serialised_read
    def list_hitl_items_by_node_run(self, run_id: str, node_run_id: str) -> list[HitLItem]:
        """Return every HITL turn for a node run, oldest first (REQ-UI-050 AC-016).

        Backs the `hitl.history` replay surface: each row is one turn carrying
        the agent's prompt (`content`) and the human's finalising reply
        (`response`, populated once the turn is resolved). Ordering by
        `turn_index` reconstructs the full chronological conversation
        regardless of node-run status, so a thread opened on an already-running
        or terminal node renders its complete history read-only.
        """
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM hitl_items WHERE run_id = ? AND node_run_id = ? ORDER BY turn_index ASC",
            (run_id, node_run_id),
        ).fetchall()
        return [_row_to_hitl(r) for r in rows]

    @serialised_read
    def list_pending_hitl_items(self) -> list[HitLItem]:
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM hitl_items WHERE status = 'pending' ORDER BY created_at ASC"
        ).fetchall()
        return [_row_to_hitl(r) for r in rows]

    @serialised_read
    def list_open_hitl_items_for_run(self, run_id: str) -> list[HitLItem]:
        """Return every still-pending HITL turn belonging to a run.

        Backs run cancellation: when a run is force-cancelled while paused on a
        human-input gate, each open turn for that run is closed so no HITL item
        is left dangling. Ordered by ``created_at`` for deterministic handling.
        """
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM hitl_items WHERE run_id = ? AND status = 'pending' "
            "ORDER BY created_at ASC",
            (run_id,),
        ).fetchall()
        return [_row_to_hitl(r) for r in rows]

    # ------------------------------------------------------------------
    # HITL dialog lifecycle (REQ-PIPELINE-048)
    # ------------------------------------------------------------------

    def create_hitl_dialog_item(
        self,
        pipeline_id: str,
        content: str,
        run_id: str,
        node_run_id: str,
        node_label: str,
        content_blocks: list[dict] | None = None,
        recommended: str | None = None,
        recommended_reason: str | None = None,
    ) -> str:
        """Insert a pending `hitl_items` dialog row with an atomically-assigned turn_index.

        Mirrors `pipeline/artalized_pipeline/runner.py:_insert_dialog_item`: the write unit
        serialises the COUNT(*) read and the INSERT so concurrent calls for
        the same (run_id, node_run_id) cannot both observe the same count and
        produce duplicate turn_index values.

        `content_blocks` (REQ-SERVER-009) carries the optional structured
        prompt content (choice/file_ref/image blocks); `None` preserves the
        v1 text-only row shape.

        Returns the generated item id.
        """
        item_id = str(uuid.uuid4())
        now = utcnow()
        serialized_blocks = json.dumps(content_blocks) if content_blocks is not None else None
        with self._writing() as conn:
            turn_index: int = conn.execute(
                "SELECT COUNT(*) FROM hitl_items WHERE run_id = ? AND node_run_id = ?",
                (run_id, node_run_id),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO hitl_items "
                "(id, pipeline_id, content, status, response, created_at, updated_at,"
                " run_id, node_run_id, node_label, turn_index, content_blocks,"
                " recommended, recommended_reason) "
                "VALUES (?, ?, ?, 'pending', NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    item_id,
                    pipeline_id,
                    content,
                    now,
                    now,
                    run_id,
                    node_run_id,
                    node_label,
                    turn_index,
                    serialized_blocks,
                    recommended,
                    recommended_reason,
                ),
            )
        return item_id

    @serialised_read
    def get_hitl_item_resolution(self, item_id: str) -> tuple[str, str | None] | None:
        """Return (status, response) for a hitl item, or None when the id is unknown."""
        conn = self._require_open()
        row = conn.execute(
            "SELECT status, response FROM hitl_items WHERE id = ?", (item_id,)
        ).fetchone()
        return (row["status"], row["response"]) if row else None

    def update_node_run_status(self, node_run_id: str, status: str) -> bool:
        """Update a `node_runs` row's status; returns True iff a row changed."""
        with self._writing() as conn:
            cursor = conn.execute(
                "UPDATE node_runs SET status = ? WHERE id = ?", (status, node_run_id)
            )
        return cursor.rowcount > 0

    @serialised_read
    def get_node_run_run_id(self, node_run_id: str) -> str | None:
        """Return the run_id owning a `node_runs` row, or None when unknown."""
        conn = self._require_open()
        row = conn.execute("SELECT run_id FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        return row["run_id"] if row else None

    @serialised_read
    def get_node_run_pipeline_id(self, node_run_id: str) -> str | None:
        """Return the `pipelines.id` a node-run belongs to (via its run), or None.

        Resolves the FK-valid pipeline id from the node-run -> run chain so a
        `hitl_items` row created for the node-run satisfies the
        `pipeline_id REFERENCES pipelines(id)` constraint. The engine's
        ``--pipeline-id`` argument is a run-scoped identifier, not the
        `pipelines` primary key, so it cannot be used for the FK directly.
        """
        conn = self._require_open()
        row = conn.execute(
            "SELECT r.pipeline_id AS pipeline_id "
            "FROM node_runs nr JOIN runs r ON nr.run_id = r.id "
            "WHERE nr.id = ?",
            (node_run_id,),
        ).fetchone()
        return row["pipeline_id"] if row else None

    @serialised_read
    def get_node_run_id_for(self, run_id: str, node_id: str) -> str | None:
        """Return the most recent `node_runs.id` for `(run_id, node_id)`, or None.

        A `(run_id, node_id)` pair maps to exactly one active node_run for the
        duration of one invocation; ordering by `start_timestamp DESC` returns
        the latest attempt when several rows exist. Lets the MCP server resolve
        its identity-contract env vars to a concrete node_run through the store
        abstraction instead of a hand-rolled raw connection.

        REQ-PIPELINE-062 AC-003: `node_id` is the caller's `ARTALIZED_NODE_ID`
        value, which for a fan-out interior node is the engine's
        branch-qualified storage key (e.g.
        `<fan-out>.branches.<index>.nodes.<inner>`), not the node's bare short
        ID -- two branch instances of the same interior node therefore spawn
        under two distinct `node_id` values and never share a row. The
        `(run_id, node_id)` lookup itself is unchanged; the per-branch
        discriminator is folded into `node_id` at the call site
        (`pipeline/artalized_pipeline/engine.py::_execute_branch_node`), so
        this query already resolves the branch-specific row by construction
        rather than falling back to "most recent" between colliding branches.
        """
        conn = self._require_open()
        row = conn.execute(
            "SELECT id FROM node_runs WHERE run_id = ? AND node_id = ? "
            "ORDER BY start_timestamp DESC LIMIT 1",
            (run_id, node_id),
        ).fetchone()
        return row["id"] if row else None

    def save_project(self, project: Project) -> None:
        with self._writing() as conn:
            # See `save_pipeline`: a project write only changes the workspace ->
            # project mapping when the row is new or its workspace path moves.
            previous = conn.execute(
                "SELECT workspace_path FROM projects WHERE id = ?", (project.id,)
            ).fetchone()
            mapping_changed = (
                previous is None or previous["workspace_path"] != project.workspace_path
            )
            try:
                # UPSERT on `id` so repeated saves of the same project update in
                # place, while genuine collisions on `name` or `workspace_path`
                # (held by a different row) raise IntegrityError — unlike
                # `INSERT OR REPLACE`, which would silently delete the conflicting
                # row and lose data.
                conn.execute(
                    """
                    INSERT INTO projects
                    (id, name, workspace_path, created_at, updated_at, owner_id, ignore_mode, config_root)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        name = excluded.name,
                        workspace_path = excluded.workspace_path,
                        updated_at = excluded.updated_at,
                        owner_id = COALESCE(projects.owner_id, excluded.owner_id)
                    """,
                    (
                        project.id,
                        project.name,
                        project.workspace_path,
                        project.created_at,
                        project.updated_at,
                        project.owner_id,
                        project.ignore_mode,
                        project.config_root,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                field = _collision_field(str(exc))
                value = project.name if field == "name" else project.workspace_path
                raise ProjectCollisionError(field, value) from exc
        if mapping_changed:
            self._workspace_mapping_generation += 1

    @serialised_read
    def get_project(self, project_id: str) -> Project | None:
        conn = self._require_open()
        row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        return _row_to_project(row) if row else None

    @serialised_read
    def get_project_by_name(self, name: str) -> Project | None:
        conn = self._require_open()
        row = conn.execute("SELECT * FROM projects WHERE name = ?", (name,)).fetchone()
        return _row_to_project(row) if row else None

    @serialised_read
    def get_project_by_workspace_path(self, workspace_path: str) -> Project | None:
        conn = self._require_open()
        row = conn.execute(
            "SELECT * FROM projects WHERE workspace_path = ?", (workspace_path,)
        ).fetchone()
        return _row_to_project(row) if row else None

    def delete_project(self, project_id: str) -> ProjectRemoval | None:
        """Delete a project row together with the rows that depend on it.

        REQ-UI-076 AC-002. Cleared in one transaction so a failure part-way
        cannot leave a project half-deregistered:

        - every `pipelines` row registered against the project's workspace
          path (the pipeline table keys on `workspace_path`, which is the
          project's identity on disk), retired rows included;
        - the `hitl_items` and `node_messages` rows that reference those
          pipelines -- they carry `REFERENCES pipelines(id)` under
          `PRAGMA foreign_keys=ON`, so the pipeline rows cannot go without
          them;
        - the project's `allowlist_entries`.

        Run history (`runs`, `node_runs`) is deliberately left in place: those
        rows carry no foreign key to `pipelines`, and deregistration removes
        reach, not the record of what already happened. The generated-pack
        records and markers of those runs are released, though: with the
        project gone no run of it can resume or replay, so each generated key
        it pinned is removed once no other run holds it and it went unused for
        the `generated_pack_unused_days` window (REQ-PLATFORM-077 AC 4).

        Returns `None` when no project holds *project_id*, so the caller can
        map the miss to a `not_found` error.
        """
        # One write unit, so the pipeline-id read and every delete below observe one
        # snapshot: a registration landing between the read and the delete
        # would otherwise survive as a pipeline pointing at a workspace whose
        # project is gone.
        with self._writing() as conn:
            project_row = conn.execute(
                "SELECT workspace_path FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            if project_row is None:
                return None

            pipeline_ids = [
                row["id"]
                for row in conn.execute(
                    "SELECT id FROM pipelines WHERE workspace_path = ?",
                    (project_row["workspace_path"],),
                )
            ]
            run_ids = self._run_ids_of_pipelines(conn, pipeline_ids)
            if pipeline_ids:
                placeholders = ",".join("?" for _ in pipeline_ids)
                conn.execute(
                    f"DELETE FROM node_messages WHERE pipeline_id IN ({placeholders})",
                    pipeline_ids,
                )
                conn.execute(
                    f"DELETE FROM hitl_items WHERE pipeline_id IN ({placeholders})",
                    pipeline_ids,
                )
                conn.execute(
                    f"DELETE FROM pipelines WHERE id IN ({placeholders})",
                    pipeline_ids,
                )
            allowlist_removed = conn.execute(
                "DELETE FROM allowlist_entries WHERE project_id = ?", (project_id,)
            ).rowcount
            conn.execute("DELETE FROM projects WHERE id = ?", (project_id,))

        # The workspace -> project mapping changed for certain: a project and
        # every pipeline pointing at its path are gone, so any memoized scope
        # resolution keyed to the old generation must be re-resolved.
        self._workspace_mapping_generation += 1
        self._release_generated_packs(project_row["workspace_path"], run_ids)
        return ProjectRemoval(
            pipeline_ids=tuple(pipeline_ids),
            allowlist_entries=max(allowlist_removed, 0),
        )

    @staticmethod
    def _run_ids_of_pipelines(conn: sqlite3.Connection, pipeline_ids: list[str]) -> list[str]:
        """The ids of every run recorded for *pipeline_ids*; none before any run was recorded."""
        if not pipeline_ids:
            return []
        placeholders = ",".join("?" for _ in pipeline_ids)
        try:
            rows = conn.execute(
                f"SELECT id FROM runs WHERE pipeline_id IN ({placeholders})", pipeline_ids
            ).fetchall()
        except sqlite3.OperationalError:
            return []
        return [row["id"] for row in rows]

    def _release_generated_packs(self, workspace_path: str, run_ids: list[str]) -> None:
        """Release the generated packs the removed project's runs pinned; best-effort."""
        if not run_ids:
            return
        try:
            # A connection of its own: the release commits by itself and then deletes
            # directories, which must not happen on the shared connection.
            with closing(
                sqlite3.connect(str(self._db_path), timeout=_BUSY_TIMEOUT_SECONDS)
            ) as conn:
                forget_generated_packs_for_runs(Path(workspace_path), conn, run_ids)
        except Exception:  # retention is best-effort and must not fail a deregistration
            logging.getLogger(__name__).exception("generated-pack release failed")

    @serialised_read
    def list_projects(self) -> list[Project]:
        conn = self._require_open()
        rows = conn.execute("SELECT * FROM projects ORDER BY created_at ASC").fetchall()
        return [_row_to_project(r) for r in rows]

    def save_node_message(self, message: NodeMessage) -> None:
        with self._writing() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO node_messages
                (id, pipeline_id, node_label, thread_type, author_id, content, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    message.id,
                    message.pipeline_id,
                    message.node_label,
                    message.thread_type.value,
                    message.author_id,
                    message.content,
                    message.created_at,
                ),
            )

    def save_audit_event(self, event: AuditEvent) -> None:
        with self._writing() as conn:
            # The store owns the on-disk timestamp representation: every audit
            # timestamp is normalized to the canonical Z-suffixed, fixed-width form
            # (run_monitor.canonicalize_timestamp) so lexicographic text order equals
            # chronological order. This is what makes the indexed SQL `since` range
            # comparison in list_audit_events correct (arch-001) and removes the
            # tz-naive-vs-tz-aware datetime comparison that crashed the handler
            # (bug-001). A value that is not valid ISO-8601 is stored verbatim.
            canonical_timestamp = canonicalize_timestamp_text(event.timestamp)
            stored_timestamp = (
                canonical_timestamp if canonical_timestamp is not None else event.timestamp
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO audit_events
                (id, event_type, timestamp, caller_identity, client_kind,
                 source_endpoint, code, node_id, requested_resource, reason)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.id,
                    event.event_type,
                    stored_timestamp,
                    event.caller_identity,
                    event.client_kind,
                    event.source_endpoint,
                    event.code,
                    event.node_id,
                    event.requested_resource,
                    event.reason,
                ),
            )

    @serialised_read
    def list_node_messages(
        self,
        pipeline_id: str,
        node_label: str,
        thread_type: ThreadType,
    ) -> list[NodeMessage]:
        conn = self._require_open()
        rows = conn.execute(
            """
            SELECT * FROM node_messages
            WHERE pipeline_id = ? AND node_label = ? AND thread_type = ?
            ORDER BY created_at ASC
            """,
            (pipeline_id, node_label, thread_type.value),
        ).fetchall()
        return [_row_to_node_message(r) for r in rows]

    def save_draft(self, draft: Draft) -> None:
        """Persist or update a HITL draft (REQ-SERVER-022 AC-002).

        The table holds at most one row per ``node_run_id``; subsequent writes
        update in place — "publish or update" semantics.
        """
        with self._writing() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO node_run_drafts
                (node_run_id, pipeline_id, draft_type, payload, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    draft.node_run_id,
                    draft.pipeline_id,
                    draft.type.value,
                    draft.payload_json(),
                    draft.updated_at,
                ),
            )

    @serialised_read
    def get_draft(self, node_run_id: str) -> Draft | None:
        """Read the current draft for a ``node_run_id``; returns ``None`` when absent."""
        conn = self._require_open()
        row = conn.execute(
            "SELECT * FROM node_run_drafts WHERE node_run_id = ?",
            (node_run_id,),
        ).fetchone()
        return _row_to_draft(row) if row else None

    @serialised_read
    def list_audit_events(
        self,
        event_type: str | None = None,
        since: str | None = None,
        limit: int = _AUDIT_LIST_MAX_ENTRIES,
    ) -> list[AuditEvent]:
        """List audit events, optionally filtered by type and a lower time bound.

        ``event_type`` filters on the exact event kind. ``since`` keeps only
        events at or after that instant: the bound is normalized to the canonical
        stored form (``canonicalize_timestamp_text``) so the comparison runs in
        SQL as an indexed ``timestamp >= ?`` range against the canonically stored
        timestamps -- correct for a bound in any valid ISO-8601 form (a tz-naive
        date, a differing microsecond precision, or a non-UTC offset), and never
        raising on a tz-naive bound. A ``since`` that is not valid ISO-8601 is
        ignored (no lower bound). ``limit`` caps the result at the most recent N
        matching events so the read and wire response stay bounded as the
        append-only trail grows; the returned list is in ascending chronological
        order. Read-only.

        This returns only the capped page; use ``list_audit_events_page`` when
        the caller needs the total match count to detect truncation (arch-003).
        """
        conn = self._require_open()
        where_clause, params = _build_audit_filter(event_type, since)
        params.append(limit)
        rows = conn.execute(
            f"SELECT * FROM (SELECT * FROM audit_events {where_clause} "
            "ORDER BY timestamp DESC LIMIT ?) ORDER BY timestamp ASC",
            params,
        ).fetchall()
        return [_row_to_audit_event(r) for r in rows]

    @serialised_read
    def count_audit_events(
        self,
        event_type: str | None = None,
        since: str | None = None,
    ) -> int:
        """Return how many audit events match the filter, ignoring the cap.

        arch-003: ``list_audit_events`` caps its result at the most recent N,
        which hides how many older matches were dropped. This reports the full
        match count so a caller can tell whether the capped list is complete.
        The query is a single indexed ``COUNT`` aggregate -- it returns one
        integer and never materializes rows, so it stays bounded in memory as
        the append-only trail grows. Read-only.
        """
        conn = self._require_open()
        where_clause, params = _build_audit_filter(event_type, since)
        row = conn.execute(
            f"SELECT COUNT(*) AS n FROM audit_events {where_clause}", params
        ).fetchone()
        return int(row["n"])

    def list_audit_events_page(
        self,
        event_type: str | None = None,
        since: str | None = None,
        limit: int = _AUDIT_LIST_MAX_ENTRIES,
    ) -> AuditEventPage:
        """List the most recent matching events plus the total match count.

        Pairs the bounded page (``list_audit_events``) with the full match count
        (``count_audit_events``) so the caller can signal truncation: when
        ``total`` exceeds ``limit`` the page holds only the newest ``limit``
        events and older matches were dropped (arch-003). Read-only.
        """
        events = self.list_audit_events(event_type=event_type, since=since, limit=limit)
        total = self.count_audit_events(event_type=event_type, since=since)
        return AuditEventPage(events=events, total=total, limit=limit)

    @serialised_read
    def get_audit_event(self, event_id: str) -> AuditEvent | None:
        """Return a single audit event by id, or ``None`` when absent. Read-only."""
        conn = self._require_open()
        row = conn.execute("SELECT * FROM audit_events WHERE id = ?", (event_id,)).fetchone()
        return _row_to_audit_event(row) if row else None

    # ------------------------------------------------------------------
    # Per-project visibility allowlist with access-level metadata
    # ------------------------------------------------------------------

    def add_allowlist_entry(self, project_id: str, email: str) -> AllowlistEntryRow:
        """Add a participant to a project's allowlist (idempotent).

        A new entry defaults to ``read-only`` access. Re-adding an existing
        entry leaves its ``subject``, ``access``, and ``added_at`` untouched so
        an owner cannot accidentally demote a promoted participant by re-adding.
        """
        with self._writing() as conn:
            known = self.get_allowlist_entry(project_id, email)
            if known is not None:
                return known
            conn.execute(
                """
                INSERT INTO allowlist_entries (project_id, email, subject, access, added_at)
                VALUES (?, ?, NULL, ?, ?)
                ON CONFLICT(project_id, email) DO NOTHING
                """,
                (project_id, email, DEFAULT_ACCESS.value, utcnow()),
            )
            entry = self.get_allowlist_entry(project_id, email)
        # The entry is guaranteed present after the INSERT ... DO NOTHING.
        assert entry is not None
        return entry

    def remove_allowlist_entry(self, project_id: str, email: str) -> bool:
        """Remove a participant from a project's allowlist (idempotent).

        Returns whether a row was deleted.
        """
        with self._writing() as conn:
            cursor = conn.execute(
                "DELETE FROM allowlist_entries WHERE project_id = ? AND email = ? COLLATE NOCASE",
                (project_id, email),
            )
        return cursor.rowcount > 0

    @serialised_read
    def get_allowlist_entry(self, project_id: str, email: str) -> AllowlistEntryRow | None:
        conn = self._require_open()
        row = conn.execute(
            "SELECT * FROM allowlist_entries WHERE project_id = ? AND email = ? COLLATE NOCASE",
            (project_id, email),
        ).fetchone()
        return _row_to_allowlist_entry(row) if row else None

    @serialised_read
    def list_allowlist_entries(self, project_id: str) -> list[AllowlistEntryRow]:
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM allowlist_entries WHERE project_id = ? ORDER BY added_at ASC",
            (project_id,),
        ).fetchall()
        return [_row_to_allowlist_entry(r) for r in rows]

    def set_allowlist_access(self, project_id: str, email: str, access: AccessLevel) -> bool:
        """Update the access level on an existing entry.

        Returns ``False`` when no matching entry exists so the caller can map it
        to the ``not_in_allowlist`` error envelope.
        """
        with self._writing() as conn:
            cursor = conn.execute(
                "UPDATE allowlist_entries SET access = ? "
                "WHERE project_id = ? AND email = ? COLLATE NOCASE",
                (access.value, project_id, email),
            )
        return cursor.rowcount > 0

    # ------------------------------------------------------------------
    # Accounts that may sign in
    # ------------------------------------------------------------------

    def set_account_access(self, email: str, access: AccountAccess) -> None:
        """Store the owner's decision about the account *email*, which ends its request."""
        with self._writing() as conn:
            conn.execute("DELETE FROM account_requests WHERE email = ?", (normalized_email(email),))
            conn.execute(
                """
                INSERT INTO account_access (email, access, changed_at) VALUES (?, ?, ?)
                ON CONFLICT(email) DO UPDATE SET
                    access = excluded.access, changed_at = excluded.changed_at
                """,
                (normalized_email(email), access.value, utcnow()),
            )

    @serialised_read
    def account_access(self) -> dict[str, AccountAccess]:
        """Return the owner's decision about every account they took one on."""
        rows = self._require_open().execute("SELECT email, access FROM account_access").fetchall()
        return {row["email"]: AccountAccess(row["access"]) for row in rows}

    def record_account_request(self, email: str) -> bool:
        """Note that *email* was refused; return whether it is on record as a request.

        It is not when the owner already decided about the account, or when too many wait.
        """
        address = normalized_email(email)
        now = datetime.now(timezone.utc)
        with self._writing() as conn:
            conn.execute(
                "DELETE FROM account_requests WHERE state = 'waiting' AND last_requested_at < ?",
                (canonicalize_timestamp(now - REQUEST_LIFETIME),),
            )
            cursor = conn.execute(
                """
                INSERT INTO account_requests
                    (email, state, first_requested_at, last_requested_at, attempts)
                SELECT :email, 'waiting', :now, :now, 1
                WHERE NOT EXISTS (SELECT 1 FROM account_access WHERE email = :email)
                    AND (
                        EXISTS (SELECT 1 FROM account_requests WHERE email = :email)
                        OR (SELECT COUNT(*) FROM account_requests WHERE state = 'waiting') < :most
                    )
                ON CONFLICT(email) DO UPDATE SET
                    last_requested_at = excluded.last_requested_at, attempts = attempts + 1
                """,
                {
                    "email": address,
                    "now": canonicalize_timestamp(now),
                    "most": MAX_WAITING_REQUESTS,
                },
            )
            return cursor.rowcount > 0

    def ignore_account_request(self, email: str) -> bool:
        """Take the request of *email* off the owner's list; return whether it was on it."""
        with self._writing() as conn:
            cursor = conn.execute(
                "UPDATE account_requests SET state = 'ignored'"
                " WHERE email = ? AND state = 'waiting'",
                (normalized_email(email),),
            )
            return cursor.rowcount > 0

    @serialised_read
    def account_requests(self) -> list[AccountRequest]:
        """Return the requests that wait for the owner, the newest first."""
        oldest = canonicalize_timestamp(datetime.now(timezone.utc) - REQUEST_LIFETIME)
        rows = self._require_open().execute(
            """
            SELECT email, first_requested_at, last_requested_at, attempts FROM account_requests
            WHERE state = 'waiting' AND last_requested_at >= ?
            ORDER BY first_requested_at DESC, email
            """,
            (oldest,),
        )
        return [AccountRequest(**row) for row in rows]

    # ------------------------------------------------------------------
    # Governed add-on registry and capability grants
    # ------------------------------------------------------------------

    def register_addon_identity(
        self,
        identity: str,
        label: str,
        manifest: str | None = None,
        *,
        publisher_id: str | None = None,
        publisher_name: str | None = None,
    ) -> AddonIdentityRow:
        """Admit an identity to the add-on namespace (idempotent).

        Re-registering an *active* identity refreshes only its operator-facing
        ``label`` and, when one is submitted, its stored ``manifest``;
        ``added_at`` and any grants it already holds are untouched, so renaming
        an add-on never silently re-opens or widens its access. Omitting the
        manifest preserves the one already stored -- the record of what the
        add-on asked for is not erased by an administrative re-registration.

        ``publisher_id``/``publisher_name`` are this registration's verified
        publisher, or both ``None`` for an unsigned one -- and, unlike the
        manifest, always *overwritten* rather than preserved on absence: a
        re-registration with no signature genuinely clears a previously
        verified publisher, the same way any other re-registration only ever
        reflects what was just submitted.

        Re-registering a *withdrawn* identity re-admits it as an add-on: the
        withdrawal marker is cleared, and because withdrawal already deleted its
        grants it comes back with none. Re-admission therefore cannot restore
        more reach than an explicit grant gives it.
        """
        with self._writing() as conn:
            conn.execute(
                """
                INSERT INTO addon_identities
                    (identity, label, added_at, withdrawn_at, manifest, publisher_id, publisher_name)
                VALUES (?, ?, ?, NULL, ?, ?, ?)
                ON CONFLICT(identity) DO UPDATE SET
                    label = excluded.label,
                    withdrawn_at = NULL,
                    manifest = COALESCE(excluded.manifest, addon_identities.manifest),
                    publisher_id = excluded.publisher_id,
                    publisher_name = excluded.publisher_name
                """,
                (identity, label, utcnow(), manifest, publisher_id, publisher_name),
            )
            row = self.get_addon_identity(identity)
        self._addon_registry_generation += 1
        # The row is guaranteed present after the upsert.
        assert row is not None
        return row

    def unregister_addon_identity(self, identity: str) -> bool:
        """Withdraw an add-on identity and every grant it holds (idempotent).

        Withdrawal is a *state change*, not a deletion: the row stays and gains a
        ``withdrawn_at`` timestamp. Deleting it would drop the server's only
        durable record that this identity belongs to the add-on namespace, and
        since an add-on identity is necessarily on the account allowlist, the
        withdrawn add-on would re-authenticate one reconnect later as an
        unconfined first-party principal -- withdrawal *widening* its reach.
        Keeping the row makes the connect path fail closed for it until an
        operator either re-registers it or releases it.

        Grants are deleted in the same transaction: leaving orphaned grants
        behind would silently re-arm the add-on on re-admission. Returns whether
        an active identity was withdrawn.
        """
        with self._writing() as conn:
            cursor = conn.execute(
                "UPDATE addon_identities SET withdrawn_at = ? "
                "WHERE identity = ? AND withdrawn_at IS NULL",
                (utcnow(), identity),
            )
            conn.execute("DELETE FROM addon_grants WHERE identity = ?", (identity,))
            # Withdrawal invalidates the registration-issued credential in the same
            # transaction: a withdrawn add-on must not be able to authenticate at
            # all, and re-admission through addon_register issues a fresh one.
            conn.execute("DELETE FROM addon_credentials WHERE identity = ?", (identity,))
        self._addon_registry_generation += 1
        self._addon_grant_generation += 1
        return cursor.rowcount > 0

    def release_addon_identity(self, identity: str) -> bool:
        """Remove a withdrawn identity from the add-on namespace entirely.

        This is the one operation that returns an identity to ordinary
        first-party use, and it is deliberately separate from withdrawal: an
        operator withdrawing a misbehaving add-on must never, as a side effect,
        hand its identity a first-party session. Only a withdrawn row is
        releasable, so releasing is always preceded by the termination that
        withdrawal performs. Returns whether a withdrawn identity was released.
        """
        with self._writing() as conn:
            cursor = conn.execute(
                "DELETE FROM addon_identities WHERE identity = ? AND withdrawn_at IS NOT NULL",
                (identity,),
            )
            conn.execute("DELETE FROM addon_grants WHERE identity = ?", (identity,))
            conn.execute("DELETE FROM addon_credentials WHERE identity = ?", (identity,))
        self._addon_registry_generation += 1
        self._addon_grant_generation += 1
        return cursor.rowcount > 0

    @serialised_read
    def get_addon_identity(self, identity: str) -> AddonIdentityRow | None:
        """Return the add-on namespace row for *identity*, active or withdrawn.

        ``None`` means the identity is not in the add-on namespace at all -- the
        only state in which it may hold a first-party session. Callers that need
        the active/withdrawn distinction read ``withdrawn_at``.
        """
        conn = self._require_open()
        row = conn.execute(
            "SELECT * FROM addon_identities WHERE identity = ?", (identity,)
        ).fetchone()
        return _row_to_addon_identity(row) if row else None

    @serialised_read
    def list_addon_identities(self) -> list[AddonIdentityRow]:
        """List every identity in the add-on namespace, withdrawn ones included.

        Withdrawn rows are operator-visible on purpose: they are the identities
        that can no longer connect at all, and the operator needs to see them to
        decide between re-registering and releasing.
        """
        conn = self._require_open()
        rows = conn.execute(
            "SELECT * FROM addon_identities ORDER BY added_at ASC, identity ASC"
        ).fetchall()
        return [_row_to_addon_identity(r) for r in rows]

    def grant_addon_capability(
        self, identity: str, capability: Capability, scope: str, pack: str = NO_PACK
    ) -> AddonGrantRow:
        """Persist a capability grant for an add-on identity (idempotent).

        Re-granting an existing (identity, capability, scope, pack) quadruple
        leaves the original ``granted_at`` in place so the audit-relevant grant
        time is not reset by a repeated administration call. ``pack`` defaults
        to ``NO_PACK`` (unqualified, today's meaning); a non-empty ``pack``
        narrows the grant to targets carrying that pack's provenance and can
        coexist with an unqualified grant, or a grant qualified to a different
        pack, for the same capability and scope.
        """
        with self._writing() as conn:
            conn.execute(
                """
                INSERT INTO addon_grants (identity, capability, scope, granted_at, pack)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(identity, capability, scope, pack) DO NOTHING
                """,
                (identity, capability.value, scope, utcnow(), pack),
            )
            row = conn.execute(
                "SELECT * FROM addon_grants "
                "WHERE identity = ? AND capability = ? AND scope = ? AND pack = ?",
                (identity, capability.value, scope, pack),
            ).fetchone()
        self._addon_grant_generation += 1
        # The row is guaranteed present after the INSERT ... DO NOTHING.
        assert row is not None
        return _row_to_addon_grant(row)

    def revoke_addon_capability(
        self, identity: str, capability: Capability, scope: str, pack: str = NO_PACK
    ) -> bool:
        """Revoke one capability grant. Returns whether a grant was removed.

        ``pack`` must match exactly what the grant was created with: omitting
        it (the ``NO_PACK`` default) revokes the unqualified grant, never a
        pack-qualified one held alongside it for the same capability and scope.
        """
        with self._writing() as conn:
            cursor = conn.execute(
                "DELETE FROM addon_grants "
                "WHERE identity = ? AND capability = ? AND scope = ? AND pack = ?",
                (identity, capability.value, scope, pack),
            )
        self._addon_grant_generation += 1
        return cursor.rowcount > 0

    def revoke_all_addon_capabilities(self, identity: str) -> int:
        """Revoke every grant an identity holds (the kill switch).

        The identity stays registered and may still connect; it simply can do
        nothing beyond the connection-lifecycle verbs. Returns the number of
        grants removed.
        """
        with self._writing() as conn:
            cursor = conn.execute("DELETE FROM addon_grants WHERE identity = ?", (identity,))
        self._addon_grant_generation += 1
        return cursor.rowcount

    @serialised_read
    def list_addon_grants(self, identity: str) -> list[AddonGrantRow]:
        """List every grant held by *identity*.

        The store stays the only place an authorization decision is sourced
        from. Callers may memoize the result against
        ``addon_grant_generation``, which every grant mutation bumps, so
        revocation still takes effect on the add-on's very next request: the
        memo is invalidated by the same operation that removes the grant.
        """
        conn = self._require_open()
        rows = conn.execute(
            """
            SELECT * FROM addon_grants WHERE identity = ?
            ORDER BY capability ASC, scope ASC, pack ASC
            """,
            (identity,),
        ).fetchall()
        return [_row_to_addon_grant(r) for r in rows]

    def grant_pack_capability(
        self, pack: str, capability: PackSandboxCapability
    ) -> PackCapabilityGrantRow:
        """Persist a sandbox capability grant for a pack (idempotent).

        Re-granting an existing (pack, capability) pair leaves the original
        ``granted_at`` in place, matching ``grant_addon_capability``. ``pack``
        defaults to nothing special here -- pass ``capabilities.NO_PACK`` (``""``)
        explicitly for an unqualified grant, which covers any target pack
        including a no-pack (workspace-local) pipeline.
        """
        with self._writing() as conn:
            conn.execute(
                """
                INSERT INTO pack_capability_grants (pack, capability, granted_at)
                VALUES (?, ?, ?)
                ON CONFLICT(pack, capability) DO NOTHING
                """,
                (pack, capability.value, utcnow()),
            )
            row = conn.execute(
                "SELECT * FROM pack_capability_grants WHERE pack = ? AND capability = ?",
                (pack, capability.value),
            ).fetchone()
        self._pack_capability_grant_generation += 1
        # The row is guaranteed present after the INSERT ... DO NOTHING.
        assert row is not None
        return _row_to_pack_capability_grant(row)

    def revoke_pack_capability(self, pack: str, capability: PackSandboxCapability) -> bool:
        """Revoke one pack sandbox capability grant. Returns whether one was removed."""
        with self._writing() as conn:
            cursor = conn.execute(
                "DELETE FROM pack_capability_grants WHERE pack = ? AND capability = ?",
                (pack, capability.value),
            )
        self._pack_capability_grant_generation += 1
        return cursor.rowcount > 0

    @serialised_read
    def list_pack_capability_grants(self, pack: str | None = None) -> list[PackCapabilityGrantRow]:
        """List pack sandbox capability grants, optionally filtered to one pack.

        With ``pack`` omitted, lists every grant on the server -- the listing
        surface an operator uses to audit who currently holds what.
        """
        conn = self._require_open()
        if pack is None:
            rows = conn.execute(
                "SELECT * FROM pack_capability_grants ORDER BY pack ASC, capability ASC"
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT * FROM pack_capability_grants WHERE pack = ?
                ORDER BY capability ASC
                """,
                (pack,),
            ).fetchall()
        return [_row_to_pack_capability_grant(r) for r in rows]

    @serialised_read
    def generated_pack_reconciled_key(self, workspace: str, pack: str) -> str | None:
        """The content key of *pack* the server last reconciled for *workspace*, or None."""
        conn = self._require_open()
        row = conn.execute(
            "SELECT generation_key FROM generated_pack_reconciliations "
            "WHERE workspace = ? AND pack = ?",
            (workspace, pack),
        ).fetchone()
        return None if row is None else row["generation_key"]

    def set_generated_pack_reconciled_key(self, workspace: str, pack: str, key: str) -> None:
        """Record that *pack*'s registrations in *workspace* match the content key *key*."""
        with self._writing() as conn:
            conn.execute(
                """
                INSERT INTO generated_pack_reconciliations
                    (workspace, pack, generation_key, reconciled_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(workspace, pack) DO UPDATE SET
                    generation_key = excluded.generation_key,
                    reconciled_at = excluded.reconciled_at
                """,
                (workspace, pack, key, utcnow()),
            )

    @serialised_read
    def pack_holds_exact_capability(self, pack: str, capability: PackSandboxCapability) -> bool:
        """Return whether a grant of *capability* names exactly *pack*.

        Unlike :meth:`pack_holds_capability`, an unqualified grant never covers the pack.
        """
        conn = self._require_open()
        row = conn.execute(
            """
            SELECT 1 FROM pack_capability_grants
            WHERE capability = ? AND pack = ?
            LIMIT 1
            """,
            (capability.value, pack),
        ).fetchone()
        return pack != NO_PACK and row is not None

    @serialised_read
    def pack_holds_capability(self, pack: str, capability: PackSandboxCapability) -> bool:
        """Return whether *pack* is covered by a grant of *capability*.

        Covered by either an exact-pack grant or an unqualified grant
        (``capabilities.NO_PACK``) -- the same covering rule
        ``addons.py::_pack_covers`` uses for add-on grants: an unqualified
        grant covers any target, including one with no pack provenance at all
        (pass ``capabilities.NO_PACK`` as *pack* for that case); a grant
        qualified to a different, named pack never falls through to cover this
        one.
        """
        conn = self._require_open()
        row = conn.execute(
            """
            SELECT 1 FROM pack_capability_grants
            WHERE capability = ? AND (pack = ? OR pack = ?)
            LIMIT 1
            """,
            (capability.value, pack, NO_PACK),
        ).fetchone()
        return row is not None

    def issue_addon_credential(self, identity: str) -> str:
        """Mint the identity's registration credential, returning the plaintext.

        The credential is a pure identity carrier: an opaque random token that
        maps to one add-on identity and encodes no capability, verb or
        workspace. Only its SHA-256 digest is stored, so the plaintext exists
        exactly once -- in the reply that carries it to the operator.

        One credential per identity: issuing replaces any previous one, which
        makes re-registration the rotation path. Replacement does not touch
        sessions the old credential already established; ending those is the
        explicit revocation path.
        """
        with self._writing() as conn:
            token = secrets.token_urlsafe(32)
            conn.execute(
                """
                INSERT INTO addon_credentials (identity, token_hash, issued_at)
                VALUES (?, ?, ?)
                ON CONFLICT(identity) DO UPDATE SET
                    token_hash = excluded.token_hash,
                    issued_at = excluded.issued_at
                """,
                (identity, _hash_addon_credential(token), utcnow()),
            )
        return token

    @serialised_read
    def resolve_addon_credential(self, token: str) -> str | None:
        """Return the *active* add-on identity *token* authenticates, or ``None``.

        Looked up live on every authentication so revocation -- deleting the
        credential row -- refuses the very next presentation. The join makes a
        credential worthless the instant its identity is withdrawn or released,
        even if a stale credential row were ever to survive.
        """
        conn = self._require_open()
        row = conn.execute(
            """
            SELECT c.identity AS identity, i.withdrawn_at AS withdrawn_at
            FROM addon_credentials c
            JOIN addon_identities i ON i.identity = c.identity
            WHERE c.token_hash = ?
            """,
            (_hash_addon_credential(token),),
        ).fetchone()
        if row is None or row["withdrawn_at"] is not None:
            return None
        return row["identity"]

    def revoke_addon_credential(self, identity: str) -> bool:
        """Delete the identity's credential without touching its registration.

        The add-on stays registered, keeps its manifest and its grants, and can
        be re-issued a credential by re-registering. Returns whether a
        credential existed.
        """
        with self._writing() as conn:
            cursor = conn.execute("DELETE FROM addon_credentials WHERE identity = ?", (identity,))
        return cursor.rowcount > 0

    @serialised_read
    def has_addon_credential(self, identity: str) -> bool:
        """Return whether *identity* currently holds an issued credential."""
        conn = self._require_open()
        row = conn.execute(
            "SELECT 1 FROM addon_credentials WHERE identity = ?", (identity,)
        ).fetchone()
        return row is not None

    # ------------------------------------------------------------------
    # Server-instance-wide workspace settings
    # ------------------------------------------------------------------

    @serialised_read
    def get_multi_user_write(self) -> bool:
        """Return the server-instance-wide multi-user-write toggle (default off)."""
        conn = self._require_open()
        row = conn.execute(
            "SELECT multi_user_write FROM workspace_settings WHERE id = 1"
        ).fetchone()
        if row is None:
            return False
        return bool(row["multi_user_write"])

    def set_multi_user_write(self, enabled: bool) -> None:
        """Persist the server-instance-wide multi-user-write toggle."""
        with self._writing() as conn:
            conn.execute(
                """
                INSERT INTO workspace_settings (id, multi_user_write)
                VALUES (1, ?)
                ON CONFLICT(id) DO UPDATE SET multi_user_write = excluded.multi_user_write
                """,
                (1 if enabled else 0,),
            )

    # ------------------------------------------------------------------
    # Chat API storage
    # ------------------------------------------------------------------

    def post_chat_message(self, run_id: str, author_user_id: str, body: str) -> ChatMessage:
        with self._writing() as conn:
            now = utcnow()
            cursor = conn.execute(
                "INSERT INTO chat_messages (run_id, thread_kind, node_run_id, author_user_id, body, created_at) "
                "VALUES (?, 'global', NULL, ?, ?, ?)",
                (run_id, author_user_id, body, now),
            )
        return ChatMessage(
            id=cursor.lastrowid,
            run_id=run_id,
            thread_kind="global",
            node_run_id=None,
            author_user_id=author_user_id,
            body=body,
            created_at=now,
        )

    @serialised_read
    def list_chat_messages(
        self, run_id: str, cursor: int = 0, page_size: int = 50
    ) -> list[ChatMessage]:
        conn = self._require_open()
        rows = conn.execute(
            "SELECT id, run_id, thread_kind, node_run_id, author_user_id, body, created_at "
            "FROM chat_messages "
            "WHERE run_id = ? AND thread_kind = 'global' AND id > ? "
            "ORDER BY id LIMIT ?",
            (run_id, cursor, page_size),
        ).fetchall()
        return [_row_to_chat_message(r) for r in rows]

    @serialised_read
    def list_hitl_messages_for_node(
        self, run_id: str, node_run_id: str, cursor: int = 0, page_size: int = 50
    ) -> list[ChatMessage]:
        conn = self._require_open()
        rows = conn.execute(
            "SELECT rowid AS id, content AS body, created_at "
            "FROM hitl_items "
            "WHERE run_id = ? AND node_run_id = ? AND rowid > ? "
            "ORDER BY rowid LIMIT ?",
            (run_id, node_run_id, cursor, page_size),
        ).fetchall()
        return [
            ChatMessage(
                id=r["id"],
                run_id=run_id,
                thread_kind="node",
                node_run_id=node_run_id,
                author_user_id=None,
                body=r["body"],
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def thread_exists(self, run_id: str, thread_key: str) -> bool:
        if thread_key == "global":
            return True
        return self.node_thread_exists(run_id, thread_key)

    def get_thread_messages(
        self, run_id: str, thread_key: str, cursor: int = 0, page_size: int = 50
    ) -> list[ChatMessage]:
        if thread_key == "global":
            return self.list_chat_messages(run_id, cursor, page_size)
        return self.list_hitl_messages_for_node(run_id, thread_key, cursor, page_size)

    @serialised_read
    def node_thread_exists(self, run_id: str, node_run_id: str) -> bool:
        conn = self._require_open()
        row = conn.execute(
            "SELECT 1 FROM hitl_items WHERE run_id = ? AND node_run_id = ? LIMIT 1",
            (run_id, node_run_id),
        ).fetchone()
        return row is not None

    def upsert_chat_read(
        self, user_id: str, run_id: str, thread_key: str, last_seen_message_id: int
    ) -> None:
        with self._writing() as conn:
            # The conditional WHERE in DO UPDATE SET silently skips the update when
            # the incoming id is not greater — only advance, never regress.
            conn.execute(
                "INSERT INTO chat_reads (user_id, run_id, thread_key, last_read_message_id) "
                "VALUES (?, ?, ?, ?) "
                "ON CONFLICT(user_id, run_id, thread_key) DO UPDATE SET "
                "last_read_message_id = excluded.last_read_message_id "
                "WHERE excluded.last_read_message_id > chat_reads.last_read_message_id",
                (user_id, run_id, thread_key, last_seen_message_id),
            )

    @serialised_read
    def list_chat_threads(self, run_id: str, user_id: str) -> list[dict]:
        conn = self._require_open()

        # Global thread
        last_msg = conn.execute(
            "SELECT id, body, created_at FROM chat_messages "
            "WHERE run_id = ? AND thread_kind = 'global' ORDER BY id DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        cr_global = conn.execute(
            "SELECT last_read_message_id FROM chat_reads "
            "WHERE user_id = ? AND run_id = ? AND thread_key = 'global'",
            (user_id, run_id),
        ).fetchone()
        last_read_global = cr_global["last_read_message_id"] if cr_global else 0
        unread_global = conn.execute(
            "SELECT COUNT(*) FROM chat_messages "
            "WHERE run_id = ? AND thread_kind = 'global' AND id > ?",
            (run_id, last_read_global),
        ).fetchone()[0]

        global_thread: dict = {
            "kind": "global",
            "thread_key": "global",
            "node_id": None,
            "node_run_id": None,
            "label": "Run Notes",
            "last_message_preview": last_msg["body"][:120] if last_msg else None,
            "last_activity_at": last_msg["created_at"] if last_msg else None,
            "unread_count": unread_global,
        }

        # Per-node threads from hitl_items (query-on-demand, no projection).
        # 3 queries per node thread; acceptable at demo scale — refactor to CTE
        # if polling from REQ-UI-039/040 makes this a hot path.
        #
        # Grouped by `node_run_id` ALONE (bug-013): a multi-turn interactive
        # agent writes one hitl_items row per turn, each carrying a distinct
        # per-turn `node_label` (the turn's prompt). Grouping by
        # `(node_run_id, node_label)` therefore emitted a separate thread per
        # turn; the whole conversation is a single thread keyed on the node run.
        node_rows = conn.execute(
            "SELECT node_run_id, MAX(created_at) AS last_at "
            "FROM hitl_items WHERE run_id = ? AND node_run_id IS NOT NULL "
            "GROUP BY node_run_id "
            "ORDER BY last_at DESC",
            (run_id,),
        ).fetchall()

        node_threads = []
        for row in node_rows:
            nrid = row["node_run_id"]
            latest_row = conn.execute(
                "SELECT content, node_label FROM hitl_items "
                "WHERE run_id = ? AND node_run_id = ? ORDER BY rowid DESC LIMIT 1",
                (run_id, nrid),
            ).fetchone()
            cr_node = conn.execute(
                "SELECT last_read_message_id FROM chat_reads "
                "WHERE user_id = ? AND run_id = ? AND thread_key = ?",
                (user_id, run_id, nrid),
            ).fetchone()
            last_read_node = cr_node["last_read_message_id"] if cr_node else 0
            unread_node = conn.execute(
                "SELECT COUNT(*) FROM hitl_items "
                "WHERE run_id = ? AND node_run_id = ? AND rowid > ?",
                (run_id, nrid, last_read_node),
            ).fetchone()[0]
            node_threads.append(
                {
                    "kind": "node",
                    # Thread key = node_run_id: the mark-read / get-thread key for
                    # node threads (see `thread_exists` / `node_thread_exists`).
                    "thread_key": nrid,
                    # `node_id` (the DAG short id the UI carries) is not stored on
                    # `hitl_items`; the API handler enriches it from `node_runs`
                    # (bug-012). Left None here so the store stays scoped to the
                    # chat/hitl tables it owns.
                    "node_id": None,
                    "node_run_id": nrid,
                    "label": (latest_row["node_label"] if latest_row else "") or "",
                    "last_message_preview": (latest_row["content"][:120] if latest_row else None),
                    "last_activity_at": row["last_at"],
                    "unread_count": unread_node,
                }
            )

        return [global_thread] + node_threads


def _row_to_pipeline(row: sqlite3.Row) -> PipelineRecord:
    keys = row.keys()
    return PipelineRecord(
        id=row["id"],
        workspace_path=row["workspace_path"],
        pipeline_config=row["pipeline_config"],
        status=PipelineStatus(row["status"]),
        retry_count=row["retry_count"],
        max_retries=row["max_retries"],
        last_error=row["last_error"],
        pid=row["pid"],
        scheduled_at=row["scheduled_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        registrant_subject=row["registrant_subject"] if "registrant_subject" in keys else None,
        registrant_email=row["registrant_email"] if "registrant_email" in keys else None,
        registrant_via_localhost=(
            bool(row["registrant_via_localhost"]) if "registrant_via_localhost" in keys else False
        ),
        quarantined=bool(row["quarantined"]) if "quarantined" in keys else False,
        retired=bool(row["retired"]) if "retired" in keys else False,
        pack=row["pack"] if "pack" in keys else None,
        retired_message=row["retired_message"] if "retired_message" in keys else None,
    )


def _row_to_hitl(row: sqlite3.Row) -> HitLItem:
    keys = row.keys()
    raw_content_blocks = row["content_blocks"] if "content_blocks" in keys else None
    return HitLItem(
        id=row["id"],
        pipeline_id=row["pipeline_id"],
        content=row["content"],
        status=HitLStatus(row["status"]),
        response=row["response"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        run_id=row["run_id"] if "run_id" in keys else None,
        node_run_id=row["node_run_id"] if "node_run_id" in keys else None,
        node_label=row["node_label"] if "node_label" in keys else None,
        turn_index=row["turn_index"] if "turn_index" in keys else 0,
        content_blocks=json.loads(raw_content_blocks) if raw_content_blocks else None,
        reprompt=bool(row["reprompt"]) if "reprompt" in keys else False,
        recommended=row["recommended"] if "recommended" in keys else None,
        recommended_reason=row["recommended_reason"] if "recommended_reason" in keys else None,
        answered_by=row["answered_by"] if "answered_by" in keys else None,
    )


def _schema_version(conn: sqlite3.Connection) -> int:
    """Return the database's `PRAGMA user_version`, 0 on a database never stamped.

    The retirement marker for one-shot *data* migrations. The column migrations
    in this module need no marker -- each re-derives its own no-op condition
    from `PRAGMA table_info` -- but a data migration that rewrites row values
    cannot, so it needs somewhere to record that it has already run. SQLite's
    `user_version` is a single integer in the database header, owned by this
    module and unused by the engine's own schema handling.
    """
    return int(conn.execute("PRAGMA user_version").fetchone()[0])


def _set_schema_version(conn: sqlite3.Connection, version: int) -> None:
    """Stamp the database's `PRAGMA user_version` (no parameter binding in a PRAGMA)."""
    conn.execute(f"PRAGMA user_version = {int(version)}")
    conn.commit()


def _migrate_pipelines(conn: sqlite3.Connection) -> None:
    # Add the registrant-identity + quarantine columns (REQ-SERVER-027). Each
    # ALTER is additive and idempotent (guarded by the PRAGMA check).
    #
    # Pre-existing rows predate the registration gate, so no registrant identity
    # was captured for them. Backfill `registrant_via_localhost = 1` so startup
    # re-validation treats them as owner-trust (locally-registered) rather than
    # quarantining every legacy pipeline on the first restart after upgrade —
    # they were created on the trusted local host before the gate existed. Rows
    # written after the migration always set the value explicitly.
    for col, defn in [
        ("registrant_subject", "TEXT"),
        ("registrant_email", "TEXT"),
        ("registrant_via_localhost", "INTEGER NOT NULL DEFAULT 1"),
        ("quarantined", "INTEGER NOT NULL DEFAULT 0"),
        # Pre-existing rows were registered before pack reconciliation existed,
        # so none of them are retired; the default backfills them as visible.
        ("retired", "INTEGER NOT NULL DEFAULT 0"),
        # Pre-existing rows were registered before pack provenance was tracked
        # as a queryable field (REQ-SERVER-033), so NULL is the correct reading
        # of that state -- exactly "not known to have come from a pack" rather
        # than an invented pack name.
        ("pack", "TEXT"),
        # The message a retired registration shows in place of its pipeline
        # (REQ-EXTENSION-138); NULL for a row retired without one.
        ("retired_message", "TEXT"),
    ]:
        _add_column_if_missing(conn, "pipelines", col, defn)
    conn.commit()


def _migrate_pack_pipeline_config_addresses(conn: sqlite3.Connection) -> None:
    """Rewrite a pre-authored/fetched-split literal `pipeline_config` in place (arch-004).

    Before the authored/fetched pack-storage split (REQ-PLATFORM-036), a pack
    pipeline's registration stored `pipeline_config` as the literal path it was
    read from -- `.artalized/packs/<pack>/pipelines/<file>` -- because that was
    the only place a pack's pipelines ever lived. `list_pack_pipeline_configs`
    now computes the pack-address form (`<pack>:pipelines/<file>`) instead, and
    `_reconcile_pack_pipelines` matches existing registrations against that
    address prefix -- so a row still carrying the old literal path is invisible
    to reconciliation, and unresolvable by `pipeline_yaml_path` once nothing is
    copied into `.artalized/packs/` under the new layout (true for every
    first-party pack, by design). This is a data migration, not a schema one:
    it rewrites the value in place, preserving the row's id, run history and
    DAG snapshot, rather than minting a fresh registration the way re-running
    pack reconciliation would.

    Runs once, then retires itself: it is gated on `PRAGMA user_version` being
    below `_SCHEMA_VERSION_PACK_ADDRESS_MIGRATION` and stamps that version on
    completion, so a database it has already swept is not full-scanned again on
    every subsequent `open()`. The rewrite would also be idempotent without the
    guard (after rewriting, a row's `pipeline_config` is colon-form and the
    literal-path prefix check below no longer matches it), but idempotent is not
    the same as free -- the scan cost was paid on every server start for a
    migration that can only ever match on the first one.

    Scoped to rows whose `pack` column names the very pack the literal path
    embeds, so a coincidental substring match against an unrelated pack, or a
    row with no pack provenance recorded at all, is left untouched.

    **Known limitation.** Only the default authored prefix
    (`.artalized/packs/<pack>/pipelines/`) is recognised. The authored layer is
    configurable per workspace via `ARTALIZED_AUTHORED_PACK_SOURCE`
    (`pack_resolution.authored_pack_source`), so a workspace whose legacy rows
    were written while that variable pointed elsewhere keeps its literal-path
    registrations after upgrade -- they stay invisible to
    `_reconcile_pack_pipelines` and unresolvable by `pipeline_yaml_path`. This
    is deliberate rather than overlooked: the override is an ambient
    *process-level* value while this function holds only a connection, with no
    workspace root and no record of which override was in force when a given
    row was written, so honouring it here would mean rewriting rows against
    whatever the current process happens to be configured with -- a worse
    failure than leaving them alone. The recovery for such a workspace is to
    re-register the affected pack's pipelines (re-running pack reconciliation
    mints fresh registrations in the current address form), at the cost of the
    old rows' run history.
    """
    if _schema_version(conn) >= _SCHEMA_VERSION_PACK_ADDRESS_MIGRATION:
        return

    legacy_root = ".artalized/" + "/".join(AUTHORED_PACK_NAMESPACE_SEGMENTS)
    rows = conn.execute(
        "SELECT id, pipeline_config, pack FROM pipelines WHERE pack IS NOT NULL AND pack != ''"
    ).fetchall()
    for row in rows:
        pack = row["pack"]
        config = row["pipeline_config"]
        legacy_prefix = f"{legacy_root}/{pack}/pipelines/"
        if not config.startswith(legacy_prefix):
            continue
        filename = config[len(legacy_prefix) :]
        if not filename or "/" in filename:
            # Not a flat file directly under pipelines/ -- not a shape
            # list_pack_pipeline_configs ever produced; leave it alone.
            continue
        conn.execute(
            "UPDATE pipelines SET pipeline_config = ? WHERE id = ?",
            (pack_address(pack, "pipelines", filename), row["id"]),
        )
    conn.commit()
    _set_schema_version(conn, _SCHEMA_VERSION_PACK_ADDRESS_MIGRATION)


def _migrate_projects(conn: sqlite3.Connection) -> None:
    # Add owner_id (REQ-SERVER-016 follow-on for agent-thread ownership gating
    # on the UI side). Pre-existing rows get NULL; the UI treats NULL as
    # ownership-unknown and falls back to read-only on the agent thread.
    existing = _column_names(conn, "projects")
    _add_column_if_missing(conn, "projects", "owner_id", "TEXT")
    # Legacy rows predate anonymous registration and read as "tracked".
    _add_column_if_missing(conn, "projects", "ignore_mode", "TEXT NOT NULL DEFAULT 'tracked'")
    # Legacy rows keep the default root, so backfill it explicitly.
    if "config_root" not in existing:
        _add_column_if_missing(conn, "projects", "config_root", "TEXT")
        conn.execute(
            "UPDATE projects SET config_root = workspace_path || '/.artalized' "
            "WHERE config_root IS NULL"
        )
    conn.commit()


def _migrate_hitl_items(conn: sqlite3.Connection) -> None:
    for col, defn in [
        ("run_id", "TEXT"),
        ("node_run_id", "TEXT"),
        ("node_label", "TEXT"),
        ("turn_index", "INTEGER NOT NULL DEFAULT 0"),
        # REQ-SERVER-009: JSON-encoded optional structured prompt content
        # (choice/file_ref/image blocks). NULL for every pre-existing
        # text-only row -- backward compatible by construction.
        ("content_blocks", "TEXT"),
        # REQ-CLI-035: 1 when the engine re-asked this turn after refusing a choice answer.
        ("reprompt", "INTEGER NOT NULL DEFAULT 0"),
        # REQ-CLI-037: the answer the gate recommends and why; NULL when the gate offers none.
        ("recommended", "TEXT"),
        ("recommended_reason", "TEXT"),
        # REQ-SERVER-013: who resolved the turn; NULL on rows from before it was recorded.
        ("answered_by", "TEXT"),
    ]:
        _add_column_if_missing(conn, "hitl_items", col, defn)
    conn.commit()


def _migrate_node_messages(conn: sqlite3.Connection) -> None:
    # node_messages is created via _SCHEMA_SQL on new databases; this migration
    # is a no-op guard that ensures the table exists on pre-schema databases.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_messages (
            id TEXT PRIMARY KEY,
            pipeline_id TEXT NOT NULL,
            node_label TEXT NOT NULL,
            thread_type TEXT NOT NULL CHECK(thread_type = 'agent'),
            author_id TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (pipeline_id) REFERENCES pipelines(id)
        );
        CREATE INDEX IF NOT EXISTS idx_node_messages_lookup
            ON node_messages (pipeline_id, node_label, thread_type);
        """
    )
    conn.commit()


def _row_to_node_message(row: sqlite3.Row) -> NodeMessage:
    return NodeMessage(
        id=row["id"],
        pipeline_id=row["pipeline_id"],
        node_label=row["node_label"],
        thread_type=ThreadType(row["thread_type"]),
        author_id=row["author_id"],
        content=row["content"],
        created_at=row["created_at"],
    )


def _row_to_project(row: sqlite3.Row) -> Project:
    keys = row.keys() if hasattr(row, "keys") else None
    return Project(
        id=row["id"],
        name=row["name"],
        workspace_path=row["workspace_path"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        owner_id=row["owner_id"] if keys and "owner_id" in keys else None,
        ignore_mode=row["ignore_mode"] if keys and "ignore_mode" in keys else "tracked",
        config_root=(row["config_root"] if keys and "config_root" in keys else None) or "",
    )


def _build_audit_filter(event_type: str | None, since: str | None) -> tuple[str, list[object]]:
    """Build the shared ``WHERE`` clause and params for audit-event queries.

    The bounded list read and the total-count read filter on the same predicate
    so the truncation signal (returned page vs. total) is computed against an
    identical filter. ``since`` is normalized to the canonical stored form so
    the comparison runs as an indexed ``timestamp >= ?`` range; a ``since`` that
    is not valid ISO-8601 is dropped (no lower bound).
    """
    conditions: list[str] = []
    params: list[object] = []
    if event_type is not None:
        conditions.append("event_type = ?")
        params.append(event_type)
    if since is not None:
        canonical_since = canonicalize_timestamp_text(since)
        if canonical_since is not None:
            conditions.append("timestamp >= ?")
            params.append(canonical_since)
    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    return where_clause, params


def _row_to_audit_event(row: sqlite3.Row) -> AuditEvent:
    return AuditEvent(
        id=row["id"],
        event_type=row["event_type"],
        timestamp=row["timestamp"],
        caller_identity=row["caller_identity"],
        client_kind=row["client_kind"],
        source_endpoint=row["source_endpoint"],
        code=row["code"],
        node_id=row["node_id"],
        requested_resource=row["requested_resource"],
        reason=row["reason"] if "reason" in row.keys() else None,
    )


def _migrate_audit_events(conn: sqlite3.Connection) -> None:
    # The CREATE TABLE IF NOT EXISTS in _SCHEMA_SQL already handles the initial
    # creation. This migration guards databases opened before the audit_events
    # table (or its timestamp index) was added to the schema.
    conn.executescript(
        "CREATE TABLE IF NOT EXISTS audit_events ("
        "id TEXT PRIMARY KEY, event_type TEXT NOT NULL, timestamp TEXT NOT NULL,"
        " caller_identity TEXT, client_kind TEXT NOT NULL, source_endpoint TEXT,"
        " code TEXT, node_id TEXT, requested_resource TEXT, reason TEXT);"
        "CREATE INDEX IF NOT EXISTS idx_audit_events_timestamp"
        " ON audit_events (timestamp);"
    )
    # Databases created before the decision code had its own column gain it
    # here. Existing rows keep a NULL reason; nothing is rewritten, because
    # the earlier producer is being removed rather than migrated.
    _add_column_if_missing(conn, "audit_events", "reason", "TEXT")
    _backfill_canonical_audit_timestamps(conn)
    conn.commit()


def _add_column_if_missing(
    conn: sqlite3.Connection, table: str, column: str, declaration: str
) -> None:
    """Add *column* to *table* when an older database predates it.

    SQLite has no ``ADD COLUMN IF NOT EXISTS``, so the existing columns are read
    from ``PRAGMA table_info`` first; adding a nullable column is a metadata-only
    operation that never rewrites the table. Parallel nodes each open the database in
    their own process, so another process can add the column between the read and the
    change: that failure means the column is there.
    """
    if column in _column_names(conn, table):
        return
    try:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")
    except sqlite3.OperationalError:
        if column not in _column_names(conn, table):
            raise


def _column_names(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _backfill_canonical_audit_timestamps(conn: sqlite3.Connection) -> int:
    # arch-001/bug-001: earlier builds persisted audit timestamps as a raw
    # `+00:00`-offset ISO string, which neither sorts nor range-compares against
    # the canonical Z-suffixed form the store now writes. Rewrite any legacy row
    # to the canonical form so the indexed `timestamp >= ?` bound stays
    # chronologically correct across mixed history.
    #
    # arch-002: the append-only audit trail grows for the server's lifetime and
    # this runs on every open(), so it must not load the whole table each start.
    # The `NOT LIKE '%Z'` predicate keeps it a cheap no-op once migrated: every
    # canonically stored timestamp ends in `Z`, so a fully-migrated table matches
    # zero rows -- no row is loaded into Python or re-canonicalized. Only genuine
    # legacy (`+00:00`) rows are ever read. Returns the number of rows rewritten.
    rows = conn.execute(
        "SELECT id, timestamp FROM audit_events WHERE timestamp NOT LIKE '%Z'"
    ).fetchall()
    rewritten = 0
    for row in rows:
        canonical = canonicalize_timestamp_text(row["timestamp"])
        if canonical is not None and canonical != row["timestamp"]:
            conn.execute(
                "UPDATE audit_events SET timestamp = ? WHERE id = ?",
                (canonical, row["id"]),
            )
            rewritten += 1
    return rewritten


def _migrate_node_run_drafts(conn: sqlite3.Connection) -> None:
    # The CREATE TABLE IF NOT EXISTS in _SCHEMA_SQL handles fresh databases;
    # this guard ensures the table exists when a pre-REQ-SERVER-022 DB is opened.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS node_run_drafts (
            node_run_id TEXT PRIMARY KEY,
            pipeline_id TEXT NOT NULL,
            draft_type TEXT NOT NULL CHECK(draft_type IN ('variables', 'file', 'json_blob')),
            payload TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    conn.commit()


def _row_to_draft(row: sqlite3.Row) -> Draft:
    return Draft(
        type=DraftType(row["draft_type"]),
        payload=json.loads(row["payload"]),
        node_run_id=row["node_run_id"],
        pipeline_id=row["pipeline_id"],
        updated_at=row["updated_at"],
    )


def _row_to_chat_message(row: sqlite3.Row) -> ChatMessage:
    return ChatMessage(
        id=row["id"],
        run_id=row["run_id"],
        thread_kind=row["thread_kind"],
        node_run_id=row["node_run_id"],
        author_user_id=row["author_user_id"],
        body=row["body"],
        created_at=row["created_at"],
    )


def _migrate_chat_tables(conn: sqlite3.Connection) -> None:
    # Single DDL source for chat tables — runs on every open() for both fresh
    # and pre-existing databases. Add ALTER TABLE statements here for additive
    # schema changes; do NOT duplicate DDL in _SCHEMA_SQL.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS chat_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            thread_kind TEXT NOT NULL CHECK(thread_kind IN ('global', 'node')),
            node_run_id TEXT,
            author_user_id TEXT NOT NULL,
            body TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_chat_messages_run
            ON chat_messages (run_id, thread_kind);
        CREATE TABLE IF NOT EXISTS chat_reads (
            user_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            thread_key TEXT NOT NULL,
            last_read_message_id INTEGER NOT NULL,
            PRIMARY KEY (user_id, run_id, thread_key)
        );
        """
    )
    conn.commit()


def _migrate_allowlist_entries(conn: sqlite3.Connection) -> None:
    # Single DDL source for the per-project allowlist; runs on every open() for
    # both fresh and pre-existing databases. The ``access`` column is added via
    # ALTER for databases created before the access-level metadata existed.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS allowlist_entries (
            project_id TEXT NOT NULL,
            email TEXT NOT NULL,
            subject TEXT,
            access TEXT NOT NULL DEFAULT 'read-only',
            added_at TEXT NOT NULL,
            PRIMARY KEY (project_id, email)
        );
        """
    )
    _add_column_if_missing(conn, "allowlist_entries", "access", "TEXT NOT NULL DEFAULT 'read-only'")
    conn.commit()


def _migrate_workspace_settings(conn: sqlite3.Connection) -> None:
    # The single-row workspace settings table; CREATE IF NOT EXISTS guards both
    # fresh and pre-existing databases. The row is created lazily on first write.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS workspace_settings (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            multi_user_write INTEGER NOT NULL DEFAULT 0
        );
        """
    )
    conn.commit()


def _migrate_addon_tables(conn: sqlite3.Connection) -> None:
    # Single DDL source for the add-on registry and grant store; CREATE IF NOT
    # EXISTS guards both fresh and pre-existing databases. A database opened
    # before governed add-on access existed simply gains two empty tables, which
    # is the deny-by-default state: no identity is an add-on and no grant exists.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS addon_identities (
            identity TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            added_at TEXT NOT NULL,
            withdrawn_at TEXT,
            publisher_id TEXT,
            publisher_name TEXT
        );

        CREATE TABLE IF NOT EXISTS addon_grants (
            identity TEXT NOT NULL,
            capability TEXT NOT NULL,
            scope TEXT NOT NULL,
            granted_at TEXT NOT NULL,
            pack TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (identity, capability, scope, pack)
        );

        CREATE INDEX IF NOT EXISTS idx_addon_grants_identity
            ON addon_grants (identity);

        CREATE TABLE IF NOT EXISTS addon_credentials (
            identity TEXT PRIMARY KEY,
            token_hash TEXT NOT NULL UNIQUE,
            issued_at TEXT NOT NULL
        );
        """
    )
    # A registry written before withdrawal was durable holds only active rows,
    # so backfilling the column as NULL is the correct reading of that state.
    _add_column_if_missing(conn, "addon_identities", "withdrawn_at", "TEXT")
    # A registry written before manifests existed simply has no stored request
    # on record for its add-ons, which NULL states exactly.
    _add_column_if_missing(conn, "addon_identities", "manifest", "TEXT")
    # A registry written before publisher signing existed has no verified
    # publisher on record for its add-ons, which NULL states exactly -- the
    # same "unsigned" reading a fresh registration gets when it declares none.
    _add_column_if_missing(conn, "addon_identities", "publisher_id", "TEXT")
    _add_column_if_missing(conn, "addon_identities", "publisher_name", "TEXT")
    conn.commit()
    _migrate_addon_grants_pack(conn)


def _migrate_addon_grants_pack(conn: sqlite3.Connection) -> None:
    """Widen `addon_grants` to key on the pack qualifier too (REQ-SERVER-033).

    SQLite cannot ALTER a primary key in place, so a pre-existing table (keyed
    on `(identity, capability, scope)`, with no `pack` column at all) is
    rebuilt rather than patched. Every existing row becomes an unqualified
    grant (`pack = ''`, `capabilities.NO_PACK`) -- exactly its meaning before
    this column existed (AC-001) -- and the new primary key lets an identity
    hold that unqualified grant alongside one or more pack-qualified grants for
    the same capability and scope.
    """
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(addon_grants)")}
    if "pack" in columns:
        return
    conn.executescript(
        """
        CREATE TABLE addon_grants_new (
            identity TEXT NOT NULL,
            capability TEXT NOT NULL,
            scope TEXT NOT NULL,
            granted_at TEXT NOT NULL,
            pack TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (identity, capability, scope, pack)
        );
        INSERT INTO addon_grants_new (identity, capability, scope, granted_at, pack)
            SELECT identity, capability, scope, granted_at, '' FROM addon_grants;
        DROP TABLE addon_grants;
        ALTER TABLE addon_grants_new RENAME TO addon_grants;
        CREATE INDEX IF NOT EXISTS idx_addon_grants_identity ON addon_grants (identity);
        """
    )
    conn.commit()


def _row_to_addon_identity(row: sqlite3.Row) -> AddonIdentityRow:
    keys = row.keys()
    return AddonIdentityRow(
        identity=row["identity"],
        label=row["label"],
        added_at=row["added_at"],
        withdrawn_at=row["withdrawn_at"],
        manifest=row["manifest"],
        publisher_id=row["publisher_id"] if "publisher_id" in keys else None,
        publisher_name=row["publisher_name"] if "publisher_name" in keys else None,
    )


def _hash_addon_credential(token: str) -> str:
    """The stored form of an add-on credential: its SHA-256 hex digest."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _row_to_addon_grant(row: sqlite3.Row) -> AddonGrantRow:
    keys = row.keys()
    return AddonGrantRow(
        identity=row["identity"],
        capability=row["capability"],
        scope=row["scope"],
        granted_at=row["granted_at"],
        pack=row["pack"] if "pack" in keys else NO_PACK,
    )


def _migrate_pack_capability_grants(conn: sqlite3.Connection) -> None:
    # Single DDL source for the per-pack sandbox capability grant store
    # (REQ-SECURITY-004); runs on every open() for both fresh and pre-existing
    # databases -- do NOT duplicate this DDL in _SCHEMA_SQL. A database opened
    # before this grant dimension existed simply gains one empty table, which
    # is the deny-by-default state: no pack holds any sandbox capability.
    #
    # Keyed on (pack, capability) rather than mirroring addon_grants's
    # (identity, capability, scope, pack) PK: the grant subject here is the
    # pack itself, not an add-on identity, and there is no per-workspace scope
    # dimension for a sandbox capability, so those columns would be meaningless.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS pack_capability_grants (
            pack TEXT NOT NULL DEFAULT '',
            capability TEXT NOT NULL,
            granted_at TEXT NOT NULL,
            PRIMARY KEY (pack, capability)
        );
        """
    )
    conn.commit()


def _migrate_generated_pack_reconciliations(conn: sqlite3.Connection) -> None:
    # The content key of each generated pack the server last reconciled per workspace
    # (REQ-PLATFORM-077): a differing current key triggers one reconciliation of that pack's
    # registrations. CREATE IF NOT EXISTS guards fresh and pre-existing databases alike.
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS generated_pack_reconciliations (
            workspace TEXT NOT NULL,
            pack TEXT NOT NULL,
            generation_key TEXT NOT NULL,
            reconciled_at TEXT NOT NULL,
            PRIMARY KEY (workspace, pack)
        );
        """
    )
    conn.commit()


def _row_to_pack_capability_grant(row: sqlite3.Row) -> PackCapabilityGrantRow:
    return PackCapabilityGrantRow(
        pack=row["pack"],
        capability=row["capability"],
        granted_at=row["granted_at"],
    )


def _row_to_allowlist_entry(row: sqlite3.Row) -> AllowlistEntryRow:
    return AllowlistEntryRow(
        project_id=row["project_id"],
        email=row["email"],
        subject=row["subject"],
        access=row["access"],
        added_at=row["added_at"],
    )


def _collision_field(message: str) -> str:
    # SQLite IntegrityError messages for UNIQUE violations use the form
    # "UNIQUE constraint failed: projects.<column>". Fall back to name when
    # neither marker is present so callers always get a well-formed error.
    if "projects.workspace_path" in message:
        return "workspace_path"
    return "name"
