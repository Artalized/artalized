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
import re
import sqlite3
import threading
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .history_blobs import (
    blob_root_for,
    blob_variable_scope,
    delete_blob,
    delete_variable_blob_references,
    ensure_blob_refs_table,
    record_blob_reference,
    store_if_large,
    variable_ref_owner,
)
from .history_blobs import load as load_blob
from .history_config import load_history_settings_or_defaults
from .ids import strip_attempt_suffix
from .timestamps import now_iso8601, to_canonical_iso8601

# REQ-PLATFORM-013 AC-005: per-value size cap on the JSON-encoded value
# (1 MB). No implicit truncation, no on-disk spillover in v1.
_MAX_VARIABLE_VALUE_BYTES = 1_048_576

# arch-003: how long a writer waits for the SQLite WAL lock before raising
# sqlite3.OperationalError ("database is locked"). The stdlib default (5s)
# is too tight once real per-branch fan-out concurrency ships multiple
# simultaneous write_output/set_variable calls; 30s gives the writer lock
# time to free up under contention instead of surfacing spuriously.
_BUSY_TIMEOUT_SECONDS = 30.0


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


_WHITESPACE_RUN_RE = re.compile(r"\s+")


def normalize_failure_signature(failure_reason: str) -> str:
    """Return the stable dedupe signature for a ``failure_reason`` string.

    Incidents are deduplicated per run by (run id, node id, failure
    signature). The signature is a sha256 digest over the
    whitespace-normalized reason text (runs of whitespace collapsed to a
    single space, leading/trailing whitespace stripped) so byte-identical
    failures repeated by retry or fan-out constructs collapse into one
    incident while any substantive difference in the reason opens a new one.
    """
    normalized = _WHITESPACE_RUN_RE.sub(" ", failure_reason).strip()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def incident_key(run_id: str, node_id: str | None, failure_signature: str) -> str:
    """Return the stable, content-derived identity of one incident.

    The escalation contract needs a per-incident identity an external
    consumer can key its own records on. The store's
    integer ``id`` cannot serve — it is an autoincrement row number, so it is
    per-workspace, per-database, and does not survive a store rebuild.

    The identity is a sha256 digest over the same triple the store dedupes on,
    ``(run_id, node_id, failure_signature)``, joined by a unit separator that
    cannot occur in any of the three parts. Deriving it from the dedupe key is
    what makes it idempotent: a repeated occurrence updates the existing row in
    place and so carries the first occurrence's key, and the same incident
    yields the same key whether a consumer receives it on the
    ``incident_created`` broadcast or recovers it later from ``incidents.list``.

    A run-level incident (no node context) hashes ``node_id`` as the empty
    string, mirroring how the store itself renders ``None`` for the UNIQUE
    constraint (bug-003), so a stored row and an in-memory record of the same
    incident can never hash differently.
    """
    parts = (run_id, node_id if node_id is not None else "", failure_signature)
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def _incident_row_to_dict(row: sqlite3.Row) -> dict:
    """Render an ``engine_incidents`` row, restoring the ``None`` node id.

    bug-003: run-level incidents store ``node_id`` as ``''`` so the UNIQUE
    dedupe constraint covers them (SQLite treats NULLs as distinct); readers
    see ``None`` again.

    Every rendered row carries ``incident_key`` — the escalation contract's
    stable identity — computed here rather than stored, so it can never drift
    from the row it describes. Attaching it at row-render time is what puts the
    identity on the headless surfaces too (``artalized-engine incidents``, a
    direct store read), so a consumer reading the store without a server sees
    the same identity the server puts on the wire. The ``node_id`` restoration
    above happens first, so a stored ``''`` and an in-memory ``None`` hash
    identically.
    """
    record = dict(row)
    if record.get("node_id") == "":
        record["node_id"] = None
    record["incident_key"] = incident_key(
        record["run_id"], record["node_id"], record["failure_signature"]
    )
    return record


def _like_prefix_pattern(prefix: str) -> str:
    """Build a SQL ``LIKE`` pattern that matches *prefix* literally, as a prefix.

    bug-025: REQ-PLATFORM-013 AC-002 specifies ``list_variables(run_id,
    scope_prefix)`` -- prefix enumeration, not an exact-scope lookup. ``%``
    and ``_`` are meaningful to SQLite's ``LIKE`` operator, so they are
    escaped with ``\\`` (the escape character declared via ``ESCAPE '\\'``
    at the call site) before appending the trailing ``%`` wildcard, keeping
    the match literal even if a scope segment ever contains one of those
    characters.
    """
    escaped = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"{escaped}%"


def infer_variable_type(value: object) -> str:
    """Map a decoded Python value to a `run_variables.type` label.

    Mirrors the type vocabulary in :mod:`output_schema`
    (``VALID_OUTPUT_TYPES``). ``bool`` is checked before ``int``/``float``
    since ``bool`` is a subclass of ``int`` in Python. Shared by the engine's
    output-capture path (``engine.py``) and the runner's ``scripted``
    test-harness seeding (``runner.py``) so the type-label vocabulary lives in
    one place next to the ``run_variables`` store it describes.
    """
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "list"
    return "string"


def encode_variable_entry(name: str, value: object) -> tuple[str, str, str]:
    """Return the ``(name, encoded value, type)`` row a ``run_variables`` write stores.

    A string is stored as is and any other value as its JSON text, so a reader
    decodes it by the type label. Shared by the MCP ``write_output`` tool and the
    single-shot output persistence so both write the same rows.
    """
    encoded = value if isinstance(value, str) else json.dumps(value)
    return (name, encoded, infer_variable_type(value))


def write_node_outputs(
    store: "SQLiteStateStore",
    variable_scope: str,
    node_key: str,
    outputs: Mapping[str, object],
) -> None:
    """Persist a node's declared outputs under the ``nodes.<node_key>.output`` scope.

    The one place that owns the storage layout of node outputs, shared by the MCP
    ``write_output`` tool and the single-shot output persistence. All entries land
    or none do.
    """
    store.set_variables(
        variable_scope,
        f"nodes.{node_key}.output",
        [encode_variable_entry(name, value) for name, value in outputs.items()],
    )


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


@dataclass(frozen=True)
class GeneratedPackRecord:
    """The generated pack a run started with: its extension, content key and runtime digests."""

    pack: str
    extension: str
    generation_key: str
    runtime_digests: dict[str, str]
    recorded_at: str


class SQLiteStateStore:
    """SQLite-backed state store for pipeline execution state.

    Spike proof-of-concept for REQ-DATA-001. Evaluates whether SQLite
    transactions solve the concurrent-write problem that arises when multiple
    agents write to shared pipeline state in parallel.

    The store is thread-safe: a per-instance lock serialises all writes so
    that concurrent callers never interleave partial transactions. SQLite's
    own WAL mode provides the durability guarantee; the lock provides the
    serialisation guarantee at the application layer.

    The DB file lives at the configured path (production default:
    ``~/.artalized/state.db``). Tests pass a ``tmp_path``-scoped path so
    they remain isolated from one another.

    Schema
    ------
    ``engine_pipelines``
        One row per registered pipeline run.  ``pipeline_id`` is the
        caller-assigned unique identifier (e.g. a UUID).  ``project_path``
        scopes the pipeline to its target workspace so the server can list
        all pipelines for a given project. The ``engine_`` table prefix
        avoids a schema collision with the server's own ``pipelines``
        registry table in the shared ``~/.artalized/state.db`` file.

    ``engine_incidents``
        One row per distinct terminal failure per run (REQ-SERVER-028).
        The engine appends incidents at the moment of unrecovered terminal
        node failure; repeat identical failures within a run increment
        ``occurrence_count`` instead of inserting clone rows. The server's
        incident API and the ``write_feedback_item`` MCP tool read and
        update this same table — no server-side copy exists.
    """

    def __init__(self, db_path: Path, blob_threshold_bytes: int | None = None) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = db_path
        self._blob_root = blob_root_for(db_path)
        self._blob_threshold_bytes = (
            blob_threshold_bytes
            if blob_threshold_bytes is not None
            else load_history_settings_or_defaults().blob_threshold_bytes
        )
        self._lock = threading.Lock()
        self._init_schema()

    def _stored_variable_value(self, scope: str, value: str) -> str:
        """Return *value*, or its blob reference for a large node input/output (REQ-SERVER-039)."""
        if not blob_variable_scope(scope):
            return value
        return store_if_large(self._blob_root, value, self._blob_threshold_bytes)

    def _resolved_variable_value(self, value: str) -> str:
        return load_blob(self._blob_root, value)

    def _release_variable_blobs(self, conn: sqlite3.Connection, digests: set[str]) -> None:
        """Delete each blob in *digests* that no registered reference still points at."""
        for digest in digests:
            still_referenced = conn.execute(
                "SELECT 1 FROM history_blob_refs WHERE digest = ? LIMIT 1", (digest,)
            ).fetchone()
            if still_referenced is None:
                delete_blob(self._blob_root, digest)

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------

    def _init_schema(self) -> None:
        with self._connect() as conn:
            # `feedback_items` and `node_executions` historically declared
            # `REFERENCES pipelines(pipeline_id)`, which is valid against the
            # engine's own `pipelines` schema below but blows up when the
            # engine's tables end up in a DB that also hosts the *server's*
            # `pipelines` table (where the PK column is `id`). The server
            # enables `PRAGMA foreign_keys=ON`, so the broken FK fired on the
            # first new INSERT and crashed registration with `foreign key
            # mismatch`. Removing the inline FK keeps the engine's tables
            # standalone — referential integrity is enforced by the engine
            # at the application level (rows are only ever written via this
            # class's methods, all of which take the same `pipeline_id`).
            conn.executescript("""
                PRAGMA journal_mode=WAL;

                CREATE TABLE IF NOT EXISTS engine_pipelines (
                    pipeline_id        TEXT PRIMARY KEY,
                    project_path       TEXT NOT NULL,
                    status             TEXT NOT NULL DEFAULT 'pending',
                    current_node       TEXT,
                    parent_pipeline_id TEXT,
                    parent_node_id     TEXT,
                    started_at         TEXT NOT NULL,
                    updated_at         TEXT NOT NULL
                );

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

                CREATE TABLE IF NOT EXISTS engine_node_executions (
                    id             INTEGER PRIMARY KEY AUTOINCREMENT,
                    pipeline_id    TEXT NOT NULL REFERENCES engine_pipelines(pipeline_id),
                    run_id         TEXT NOT NULL,
                    node_id        TEXT NOT NULL,
                    short_id       TEXT,
                    instance_index INTEGER NOT NULL DEFAULT 0,
                    status         TEXT NOT NULL DEFAULT 'running',
                    output         TEXT,
                    session_id     TEXT,
                    error          TEXT,
                    started_at     TEXT NOT NULL,
                    completed_at   TEXT,
                    UNIQUE(pipeline_id, run_id, node_id, instance_index)
                );

                CREATE TABLE IF NOT EXISTS run_variables (
                    run_id     TEXT NOT NULL,
                    scope      TEXT NOT NULL,
                    key        TEXT NOT NULL,
                    value      TEXT NOT NULL,
                    type       TEXT NOT NULL,
                    written_at TEXT NOT NULL,
                    PRIMARY KEY (run_id, scope, key)
                );

                CREATE TABLE IF NOT EXISTS run_generated_packs (
                    run_id          TEXT NOT NULL,
                    pack            TEXT NOT NULL,
                    extension       TEXT NOT NULL,
                    generation_key  TEXT NOT NULL,
                    runtime_digests TEXT NOT NULL,
                    recorded_at     TEXT NOT NULL,
                    PRIMARY KEY (run_id, pack)
                );
            """)
            ensure_blob_refs_table(conn)
            self._migrate(conn)
            self._migrate_run_variables(conn)

    def _migrate(self, conn: sqlite3.Connection) -> None:
        # REQ-SERVER-028: the incidents table replaces the dead
        # `engine_feedback_items` table in place. The legacy table never had a
        # producer, reader, or surfacing, so there is no data to carry over —
        # drop it outright (same forward-only precedent as the
        # `engine_run_variables` drop in `_migrate_run_variables`).
        conn.execute("DROP TABLE IF EXISTS engine_feedback_items")
        for stmt in [
            "ALTER TABLE engine_pipelines ADD COLUMN parent_pipeline_id TEXT",
            "ALTER TABLE engine_pipelines ADD COLUMN parent_node_id TEXT",
            # REQ-PIPELINE-029: short_id stored alongside the UUID-keyed
            # node_id so monitor/log surfaces can show the human-readable
            # alias without altering the storage key.
            "ALTER TABLE engine_node_executions ADD COLUMN short_id TEXT",
            # REQ-PIPELINE-063 AC-003: the Agent Watchdog's actual attempts
            # made and (best-effort, possibly unmeasured) budget consumed,
            # so operators can tune `max_attempts`/`max_budget` from
            # real-world recovery patterns. NULL on a pre-existing incident
            # row (recorded before this column existed) reads identically to
            # "no watchdog was configured for that failure" -- indistinguishable
            # from a genuinely watchdog-less incident, which is the correct
            # reading for historical rows.
            "ALTER TABLE engine_incidents ADD COLUMN attempts INTEGER",
            "ALTER TABLE engine_incidents ADD COLUMN budget_consumed INTEGER",
        ]:
            try:
                conn.execute(stmt)
            except sqlite3.OperationalError:
                pass  # column already exists

        existing_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(engine_node_executions)").fetchall()
        }
        if "instance_index" not in existing_cols:
            # REQ-PIPELINE-012: SQLite cannot drop a UNIQUE constraint in place,
            # so we rebuild the table to widen the key from (pipeline_id, node_id)
            # to (pipeline_id, node_id, instance_index). Existing rows are
            # back-filled with instance_index=0 (the implicit single-execution
            # baseline).
            conn.executescript("""
                BEGIN;
                ALTER TABLE engine_node_executions RENAME TO _engine_node_executions_old;
                CREATE TABLE engine_node_executions (
                    id             INTEGER PRIMARY KEY AUTOINCREMENT,
                    pipeline_id    TEXT NOT NULL REFERENCES engine_pipelines(pipeline_id),
                    node_id        TEXT NOT NULL,
                    short_id       TEXT,
                    instance_index INTEGER NOT NULL DEFAULT 0,
                    status         TEXT NOT NULL DEFAULT 'running',
                    output         TEXT,
                    session_id     TEXT,
                    error          TEXT,
                    started_at     TEXT NOT NULL,
                    completed_at   TEXT,
                    UNIQUE(pipeline_id, node_id, instance_index)
                );
                INSERT INTO engine_node_executions
                    (id, pipeline_id, node_id, instance_index, status, output,
                     session_id, error, started_at, completed_at)
                SELECT id, pipeline_id, node_id, 0, status, output,
                       session_id, error, started_at, completed_at
                  FROM _engine_node_executions_old;
                DROP TABLE _engine_node_executions_old;
                COMMIT;
            """)

        existing_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(engine_node_executions)").fetchall()
        }
        if "run_id" not in existing_cols:
            # REQ-PIPELINE-047: widen the execution key from
            # (pipeline_id, node_id, instance_index) to
            # (pipeline_id, run_id, node_id, instance_index) so re-triggering the
            # same pipeline re-spawns its fan-out branches under a fresh run_id
            # instead of colliding with a prior run's rows on insert (which left
            # the downstream merge gate stuck). SQLite cannot alter a UNIQUE
            # constraint in place, so the table is rebuilt. Existing rows are
            # back-filled with run_id = pipeline_id -- the same legacy single-run
            # identity the engine uses when no explicit run_id is supplied
            # (variable_scope_run_id) -- so prior rows survive as the first run's
            # historical instances with no data loss.
            conn.executescript("""
                BEGIN;
                ALTER TABLE engine_node_executions RENAME TO _engine_node_executions_old;
                CREATE TABLE engine_node_executions (
                    id             INTEGER PRIMARY KEY AUTOINCREMENT,
                    pipeline_id    TEXT NOT NULL REFERENCES engine_pipelines(pipeline_id),
                    run_id         TEXT NOT NULL,
                    node_id        TEXT NOT NULL,
                    short_id       TEXT,
                    instance_index INTEGER NOT NULL DEFAULT 0,
                    status         TEXT NOT NULL DEFAULT 'running',
                    output         TEXT,
                    session_id     TEXT,
                    error          TEXT,
                    started_at     TEXT NOT NULL,
                    completed_at   TEXT,
                    UNIQUE(pipeline_id, run_id, node_id, instance_index)
                );
                INSERT INTO engine_node_executions
                    (id, pipeline_id, run_id, node_id, short_id, instance_index,
                     status, output, session_id, error, started_at, completed_at)
                SELECT id, pipeline_id, pipeline_id, node_id, short_id, instance_index,
                       status, output, session_id, error, started_at, completed_at
                  FROM _engine_node_executions_old;
                DROP TABLE _engine_node_executions_old;
                COMMIT;
            """)

        # Strip the historic `REFERENCES pipelines(pipeline_id)` FK from any
        # existing tables. The clause is invalid whenever this DB is shared
        # with the server (which owns a `pipelines` table whose PK column is
        # `id`, not `pipeline_id`); with `PRAGMA foreign_keys=ON` the broken
        # constraint fires on every INSERT into `pipelines` and crashes the
        # server's register_pipeline. The new schema declares these tables
        # without an inline FK, but `CREATE TABLE IF NOT EXISTS` does not
        # update existing tables, so rebuild them here when the FK is still
        # in place. Schema-only operation — all rows are preserved.
        for table in ("feedback_items", "node_executions"):
            fks = conn.execute(f"PRAGMA foreign_key_list({table})").fetchall()
            if not fks:
                continue
            columns = [row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()]
            joined = ", ".join(columns)
            if table == "feedback_items":
                new_schema = """
                    CREATE TABLE feedback_items (
                        id          INTEGER PRIMARY KEY AUTOINCREMENT,
                        pipeline_id TEXT NOT NULL,
                        node_id     TEXT,
                        message     TEXT NOT NULL,
                        resolved    INTEGER NOT NULL DEFAULT 0,
                        created_at  TEXT NOT NULL
                    )
                """
            else:
                new_schema = """
                    CREATE TABLE node_executions (
                        id             INTEGER PRIMARY KEY AUTOINCREMENT,
                        pipeline_id    TEXT NOT NULL,
                        node_id        TEXT NOT NULL,
                        instance_index INTEGER NOT NULL DEFAULT 0,
                        status         TEXT NOT NULL DEFAULT 'running',
                        output         TEXT,
                        session_id     TEXT,
                        error          TEXT,
                        started_at     TEXT NOT NULL,
                        completed_at   TEXT,
                        UNIQUE(pipeline_id, node_id, instance_index)
                    )
                """
            conn.executescript(
                f"BEGIN;"
                f"ALTER TABLE {table} RENAME TO _{table}_old;"
                f"{new_schema};"
                f"INSERT INTO {table} ({joined}) SELECT {joined} FROM _{table}_old;"
                f"DROP TABLE _{table}_old;"
                f"COMMIT;"
            )

    def _migrate_run_variables(self, conn: sqlite3.Connection) -> None:
        """Backfill `run_variables` from the legacy `engine_run_variables` table.

        REQ-PLATFORM-013 (Notes): `engine_run_variables` (keyed `(pipeline_id,
        run_id, key)`, no `scope`/`type` columns) was shipped ad hoc to satisfy
        REQ-PIPELINE-028 AC-005 before the `scope`/`type` columns this
        requirement's consumers need existed. Every legacy key follows the
        fixed-shape `nodes.<id>.input.<param>` or `nodes.<id>.output.<key>`
        (exactly three leading dot-separated segments), so splitting on the
        *first three* dots recovers `(scope, key)` losslessly even when
        `<param>`/`<key>` itself contains a literal `.` -- splitting on the
        *last* dot would misattribute such a leaf key (bug-010). Forward-only
        and idempotent: once `engine_run_variables` is dropped (below), later
        calls find no such table and this becomes a no-op (REQ-PLATFORM-013
        AC-003).
        """
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        if "engine_run_variables" not in tables:
            return
        now = _now()
        legacy_rows = conn.execute(
            "SELECT run_id, key, value, written_at FROM engine_run_variables"
        ).fetchall()
        for run_id, key, value, written_at in legacy_rows:
            # Fixed shape: "nodes" "." <id> "." ("input"|"output") "." <leaf>.
            # A `maxsplit=3` split isolates the leaf key as a single final
            # segment regardless of any dots it itself contains.
            segments = key.split(".", 3)
            if (
                len(segments) != 4
                or segments[0] != "nodes"
                or segments[2] not in ("input", "output")
            ):
                # Defensive: a legacy key that doesn't match the expected
                # shape has no scope to recover; skip rather than write a
                # malformed row.
                continue
            scope = ".".join(segments[:3])
            leaf_key = segments[3]
            conn.execute(
                """
                INSERT OR IGNORE INTO run_variables
                    (run_id, scope, key, value, type, written_at)
                VALUES (?, ?, ?, ?, 'string', ?)
                """,
                (run_id, scope, leaf_key, value, written_at or now),
            )
        conn.execute("DROP TABLE engine_run_variables")

    # ------------------------------------------------------------------
    # Connection helper
    # ------------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._db_path, check_same_thread=False, timeout=_BUSY_TIMEOUT_SECONDS
        )
        conn.row_factory = sqlite3.Row
        return conn

    # ------------------------------------------------------------------
    # Pipeline operations
    # ------------------------------------------------------------------

    def register_pipeline(
        self,
        pipeline_id: str,
        project_path: str,
        parent_pipeline_id: str | None = None,
        parent_node_id: str | None = None,
    ) -> None:
        """Register a new pipeline run.

        Args:
            pipeline_id: Caller-assigned unique identifier for this run.
            project_path: Absolute path to the target project workspace.
            parent_pipeline_id: ID of the parent pipeline when this is a nested
                pipeline invoked via a ``pipeline`` node (REQ-PIPELINE-010).
            parent_node_id: Node ID in the parent pipeline that triggered this
                nested pipeline run.
        """
        now = _now()
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO engine_pipelines
                        (pipeline_id, project_path, status, parent_pipeline_id,
                         parent_node_id, started_at, updated_at)
                    VALUES (?, ?, 'pending', ?, ?, ?, ?)
                    """,
                    (pipeline_id, project_path, parent_pipeline_id, parent_node_id, now, now),
                )

    def update_status(
        self,
        pipeline_id: str,
        status: str,
        current_node: str | None = None,
    ) -> None:
        """Update the execution status of a pipeline.

        Args:
            pipeline_id: Pipeline to update.
            status: New status value (e.g. ``"running"``, ``"complete"``,
                ``"failed"``).
            current_node: ID of the node currently executing, or
                ``None`` if the pipeline is not mid-execution.
        """
        now = _now()
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    UPDATE engine_pipelines
                       SET status = ?, current_node = ?, updated_at = ?
                     WHERE pipeline_id = ?
                    """,
                    (status, current_node, now, pipeline_id),
                )

    def get_pipeline(self, pipeline_id: str) -> dict | None:
        """Return the pipeline record for the given ID, or ``None`` if not found.

        Args:
            pipeline_id: Pipeline to look up.

        Returns:
            Dict with keys ``pipeline_id``, ``project_path``, ``status``,
            ``current_node``, ``started_at``, and ``updated_at``, or ``None``.
            Incidents are queried separately via :meth:`list_incidents`.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM engine_pipelines WHERE pipeline_id = ?",
                (pipeline_id,),
            ).fetchone()
            if row is None:
                return None
        return dict(row)

    def list_pipelines(self, project_path: str) -> list[dict]:
        """Return all pipeline records for the given project path.

        This is the query the Artalized server uses to surface active
        engine_pipelines for a registered project.

        Args:
            project_path: Absolute path to the target project workspace.

        Returns:
            List of pipeline dicts (same shape as :meth:`get_pipeline`),
            ordered by ``started_at`` descending.
        """
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM engine_pipelines
                 WHERE project_path = ?
                 ORDER BY started_at DESC
                """,
                (project_path,),
            ).fetchall()
        return [dict(row) for row in rows]

    # ------------------------------------------------------------------
    # Incident operations (REQ-SERVER-028)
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
        attempts: int | None = None,
        budget_consumed: int | None = None,
    ) -> dict:
        """Record a terminal failure as an incident, deduplicated per run.

        Dedupe key is ``(run_id, node_id, failure_signature)`` where the
        signature derives from the whitespace-normalized ``failure_reason``.
        A repeat identical failure increments the existing row's
        ``occurrence_count`` and refreshes ``last_occurred_at`` instead of
        inserting a clone; a different failure reason on the same node opens
        a separate incident.

        Args:
            run_id: Run the failure occurred in.
            pipeline_id: Pipeline the run belongs to.
            failure_reason: Terminal failure reason (plain string or JSON
                envelope), stored verbatim.
            node_id: Failed node's storage key, or ``None`` for run-level
                failures with no node context.
            node_type: Failed node's declared type, when known.
            output_detail: Captured stdout/stderr or structured output
                detail, when available.
            severity: Severity label; producers default to ``"error"``.
            suggested_fix: Optional free-text suggested persistent fix.
            attempts: Agent Watchdog recovery attempts actually made for this
                node (REQ-PIPELINE-063 AC-003), or ``None`` when no watchdog
                was configured for this failure.
            budget_consumed: Agent Watchdog token budget consumed across
                those attempts, best-effort and possibly ``None`` (never
                measured) even when ``attempts`` is set.

        Returns:
            The stored incident row as a dict, plus a ``created`` key that is
            ``True`` only when this call inserted a new row (first occurrence
            of the failure signature within the run) — the broadcast gate.
        """
        signature = normalize_failure_signature(failure_reason)
        # bug-003: node_id is stored as '' (never NULL) so the UNIQUE
        # constraint always covers the dedupe key — SQLite treats NULLs as
        # distinct, which would let run-level incidents slip past the
        # constraint. Reads translate '' back to None.
        stored_node_id = node_id if node_id is not None else ""
        now = now_iso8601()
        with self._lock:
            with self._connect() as conn:
                # bug-003: a single atomic upsert instead of SELECT-then-INSERT.
                # The per-process lock cannot serialise the engine process
                # against the server's MCP writer on the shared DB file; the
                # ON CONFLICT clause makes the loser of a cross-process race
                # increment the winner's row instead of raising
                # sqlite3.IntegrityError out of the terminal-failure path.
                # occurrence_count == 1 identifies a freshly inserted row
                # (updates always increment from >= 1). `attempts`/
                # `budget_consumed` refresh to the latest occurrence's values
                # on conflict (REQ-PIPELINE-063), same as `last_occurred_at`.
                row = conn.execute(
                    """
                    INSERT INTO engine_incidents
                        (run_id, pipeline_id, node_id, node_type,
                         failure_signature, failure_reason, output_detail,
                         severity, suggested_fix, attempts, budget_consumed,
                         occurrence_count, created_at, last_occurred_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                    ON CONFLICT (run_id, node_id, failure_signature)
                    DO UPDATE SET
                        occurrence_count = occurrence_count + 1,
                        last_occurred_at = excluded.last_occurred_at,
                        attempts = excluded.attempts,
                        budget_consumed = excluded.budget_consumed
                    RETURNING *
                    """,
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
                        attempts,
                        budget_consumed,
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
    ) -> list[dict]:
        """Return incident rows, optionally filtered, newest occurrence first.

        Args:
            run_id: When given, only incidents of this run.
            pipeline_id: When given, only incidents whose stored pipeline id
                matches, or whose run belongs to this pipeline in the ``runs``
                table (covers both the engine-config id and the server
                registry id keying of a run).
            resolved: When given, only incidents with this resolved state.
        """
        with self._connect() as conn:
            has_runs_table = (
                conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'runs'"
                ).fetchone()
                is not None
            )
            clauses: list[str] = []
            params: list[object] = []
            if run_id is not None:
                clauses.append("run_id = ?")
                params.append(run_id)
            if pipeline_id is not None:
                if has_runs_table:
                    clauses.append(
                        "(pipeline_id = ? OR run_id IN (SELECT id FROM runs WHERE pipeline_id = ?))"
                    )
                    params.extend([pipeline_id, pipeline_id])
                else:
                    # A standalone engine DB may predate the identity tables;
                    # fall back to the stored pipeline_id column alone.
                    clauses.append("pipeline_id = ?")
                    params.append(pipeline_id)
            if resolved is not None:
                clauses.append("resolved = ?")
                params.append(1 if resolved else 0)
            where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
            rows = conn.execute(
                f"SELECT * FROM engine_incidents{where} ORDER BY last_occurred_at DESC, id DESC",
                tuple(params),
            ).fetchall()
        return [_incident_row_to_dict(row) for row in rows]

    def get_incident(self, incident_id: int) -> dict | None:
        """Return one incident row by id, or ``None`` when absent."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM engine_incidents WHERE id = ?",
                (incident_id,),
            ).fetchone()
        return _incident_row_to_dict(row) if row is not None else None

    def resolve_incident(self, incident_id: int) -> bool:
        """Mark one incident resolved; one action per distinct incident.

        Returns:
            ``True`` when a row was updated, ``False`` when no incident with
            this id exists.
        """
        with self._lock:
            with self._connect() as conn:
                cursor = conn.execute(
                    "UPDATE engine_incidents SET resolved = 1 WHERE id = ?",
                    (incident_id,),
                )
        return cursor.rowcount > 0

    # ------------------------------------------------------------------
    # Variable store operations (REQ-PLATFORM-013, REQ-PIPELINE-028, REQ-PIPELINE-033)
    # ------------------------------------------------------------------

    def set_variable(
        self,
        run_id: str,
        scope: str,
        key: str,
        value: str,
        value_type: str,
    ) -> None:
        """Persist a run-scoped variable entry (REQ-PLATFORM-013 AC-001/AC-002).

        UPSERT semantics keyed by ``(run_id, scope, key)`` — a second write to
        the same triple replaces the prior value, which REQ-PIPELINE-033
        AC-004/AC-008 rely on for write_output idempotency and retry
        correction.

        Args:
            run_id: Run this variable belongs to.
            scope: Dotted scope path, e.g. ``nodes.<id>.input`` or
                ``nodes.<id>.output``.
            key: Leaf key within *scope*, e.g. a param or output name.
            value: JSON-encoded (or plain string) value.
            value_type: One of the declared output types (``string``,
                ``number``, ``boolean``, ``enum``, ``object``, ``list``);
                informational — validation itself checks the decoded value
                against the node's declared schema, not this column.

        Raises:
            VariableSizeError: When the UTF-8 encoded *value* exceeds the
                1 MB cap (REQ-PLATFORM-013 AC-005).
        """
        size = len(value.encode("utf-8"))
        if size > _MAX_VARIABLE_VALUE_BYTES:
            raise VariableSizeError(run_id, scope, key, size)
        now = _now()
        with self._lock:
            with self._connect() as conn:
                stored = self._stored_variable_value(scope, value)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO run_variables
                        (run_id, scope, key, value, type, written_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (run_id, scope, key, stored, value_type, now),
                )
                record_blob_reference(conn, variable_ref_owner(run_id), f"{scope}/{key}", stored)

    def set_variables(self, run_id: str, scope: str, entries: list[tuple[str, str, str]]) -> None:
        """Persist several ``(key, value, value_type)`` entries under one scope atomically.

        Mirrors ``server/artalized_server/store.py``'s accessor of the same
        name. Every size cap is checked before the first row is written and
        the rows commit in one transaction, so a failing entry leaves none of
        the batch persisted -- and a node's inputs or outputs cost one commit
        rather than one per key.

        Raises:
            VariableSizeError: When any entry's UTF-8 encoded value exceeds
                the 1 MB cap (REQ-PLATFORM-013 AC-005).
        """
        for key, value, _value_type in entries:
            size = len(value.encode("utf-8"))
            if size > _MAX_VARIABLE_VALUE_BYTES:
                raise VariableSizeError(run_id, scope, key, size)
        if not entries:
            return
        now = _now()
        with self._lock:
            with self._connect() as conn:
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
                    record_blob_reference(
                        conn, variable_ref_owner(run_id), f"{scope}/{key}", stored
                    )

    def record_generated_pack(
        self,
        run_id: str,
        pack: str,
        extension: str,
        key: str,
        runtime_digests: Mapping[str, str],
    ) -> None:
        """Record the generated pack *pack* a run started with; the first record wins.

        A re-execution of the run (resume, repair, replay) reads this row instead of the
        workspace's current key, so the run keeps the files it began with.
        """
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO run_generated_packs
                        (run_id, pack, extension, generation_key, runtime_digests, recorded_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        pack,
                        extension,
                        key,
                        json.dumps(dict(runtime_digests), sort_keys=True),
                        now_iso8601(),
                    ),
                )

    def generated_packs_for_run(self, run_id: str) -> dict[str, GeneratedPackRecord]:
        """Return the generated packs recorded for *run_id*, keyed by pack name."""
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT pack, extension, generation_key, runtime_digests, recorded_at
                    FROM run_generated_packs WHERE run_id = ?
                    """,
                    (run_id,),
                ).fetchall()
        return {
            row[0]: GeneratedPackRecord(row[0], row[1], row[2], json.loads(row[3]), row[4])
            for row in rows
        }

    def delete_generated_packs_for_run(self, run_id: str) -> None:
        """Drop the generated-pack records of *run_id* (run history removal)."""
        with self._lock:
            with self._connect() as conn:
                conn.execute("DELETE FROM run_generated_packs WHERE run_id = ?", (run_id,))

    def get_variable(self, run_id: str, scope: str, key: str) -> str | None:
        """Read a previously-written run-scoped variable (REQ-PLATFORM-013 AC-002).

        Returns the raw stored value for ``(run_id, scope, key)``, or
        ``None`` when no matching row exists.
        """
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT value FROM run_variables WHERE run_id = ? AND scope = ? AND key = ?",
                    (run_id, scope, key),
                ).fetchone()
                return self._resolved_variable_value(row[0]) if row else None

    def get_variable_type(self, run_id: str, scope: str, key: str) -> str | None:
        """Return the stored `type` label for a variable, or ``None`` if absent."""
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT type FROM run_variables WHERE run_id = ? AND scope = ? AND key = ?",
                    (run_id, scope, key),
                ).fetchone()
                return row[0] if row else None

    def list_variables(self, run_id: str, scope_prefix: str) -> dict[str, str]:
        """Return every ``{key: value}`` pair whose scope starts with *scope_prefix*.

        Args:
            run_id: Run to query.
            scope_prefix: Scope prefix to enumerate (REQ-PLATFORM-013 AC-002).
                A full scope such as ``nodes.<id>.output`` matches only that
                scope's own keys -- the shape every caller uses today, e.g.
                collecting every key an agent's ``write_output`` calls wrote
                during one node invocation (REQ-PIPELINE-033 AC-004/AC-007).
                A shorter prefix such as ``nodes.<fanout_id>.branches.``
                enumerates keys across every scope it covers, the semantics a
                future per-branch fan-out consumer (REQ-PIPELINE-031) needs.
        """
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT key, value FROM run_variables "
                    "WHERE run_id = ? AND scope LIKE ? ESCAPE '\\'",
                    (run_id, _like_prefix_pattern(scope_prefix)),
                ).fetchall()
                return {row[0]: self._resolved_variable_value(row[1]) for row in rows}

    def list_run_variables(
        self, run_id: str, scopes: Collection[str] | None = None
    ) -> list[dict[str, str]]:
        """Return persisted variable rows for *run_id*.

        When *scopes* is ``None`` (default) every scope/key row for the run is
        returned. When a scope collection is supplied the read is narrowed in
        SQL to those exact scopes -- pipeline resume (REQ-PLATFORM-013 AC-004)
        passes the completed producers' output scopes so it materializes only
        the rows it restores rather than every input/intermediate scope. Each
        row is a mapping with ``scope``, ``key``, ``value``, and ``type``
        entries; the caller reconstructs the in-memory scope from these so
        downstream ``${nodes.*}`` inputs resolve from already-persisted upstream
        outputs without re-executing their producers. An empty *scopes*
        collection returns ``[]`` without querying.
        """
        if scopes is not None and not scopes:
            return []
        with self._lock:
            with self._connect() as conn:
                if scopes is None:
                    rows = conn.execute(
                        "SELECT scope, key, value, type FROM run_variables WHERE run_id = ?",
                        (run_id,),
                    ).fetchall()
                else:
                    scope_list = list(scopes)
                    placeholders = ",".join("?" for _ in scope_list)
                    rows = conn.execute(
                        "SELECT scope, key, value, type FROM run_variables "
                        f"WHERE run_id = ? AND scope IN ({placeholders})",
                        (run_id, *scope_list),
                    ).fetchall()
                return [
                    {
                        "scope": row["scope"],
                        "key": row["key"],
                        "value": self._resolved_variable_value(row["value"]),
                        "type": row["type"],
                    }
                    for row in rows
                ]

    def clear_scope(self, run_id: str, scope: str) -> None:
        """Delete every variable written under *scope* for *run_id*."""
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "DELETE FROM run_variables WHERE run_id = ? AND scope = ?",
                    (run_id, scope),
                )
                self._release_variable_blobs(
                    conn, delete_variable_blob_references(conn, run_id, scope)
                )

    def clear_undeclared_keys(
        self, run_id: str, scope: str, declared_keys: "set[str] | frozenset[str]"
    ) -> None:
        """Delete only the *scope* keys for *run_id* that are NOT in *declared_keys*.

        Used by the AC-008 agent-output retry loop (bug-011 fix) to discard a
        rejected attempt's schema-undeclared keys before re-invoking the
        agent, while leaving every declared key untouched -- valid or not.
        A full ``clear_scope`` would wipe already-correct keys the agent
        reasonably does not rewrite on the next attempt, causing a spurious
        "required key is missing" failure that burns the retry budget on an
        artifact of the retry mechanism rather than a real correction
        failure. A declared key that was invalid on this attempt survives
        untouched so the same validation error resurfaces if the agent
        doesn't fix it, or is corrected in place via the AC-004 UPSERT if it
        does.
        """
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT key FROM run_variables WHERE run_id = ? AND scope = ?",
                    (run_id, scope),
                ).fetchall()
                stale_keys = [row[0] for row in rows if row[0] not in declared_keys]
                if not stale_keys:
                    return
                placeholders = ",".join("?" for _ in stale_keys)
                conn.execute(
                    f"DELETE FROM run_variables WHERE run_id = ? AND scope = ? "
                    f"AND key IN ({placeholders})",
                    (run_id, scope, *stale_keys),
                )
                self._release_variable_blobs(
                    conn, delete_variable_blob_references(conn, run_id, scope, stale_keys)
                )

    # ------------------------------------------------------------------
    # Node execution operations
    # ------------------------------------------------------------------

    def record_node_start(
        self,
        pipeline_id: str,
        node_id: str,
        instance_index: int = 0,
        short_id: str | None = None,
        *,
        run_id: str | None = None,
    ) -> None:
        """Record that a pipeline node has started executing.

        Args:
            pipeline_id: Pipeline this node belongs to.
            node_id: DAG node identifier — the storage key. When the YAML
                declares a sibling ``uuid:`` (REQ-PIPELINE-029) this is the
                UUID; otherwise it's the short ID.
            instance_index: Per-instance index. ``0`` for ordinary nodes;
                fan-out instances pass ``0..N-1`` (REQ-PIPELINE-012).
            short_id: Optional human-readable alias for the node
                (REQ-PIPELINE-029). Present when ``node_id`` is a UUID; ``None``
                when ``node_id`` already IS the short ID. Stored alongside the
                storage key for display purposes only.
            run_id: Run this execution belongs to, part of the row's unique key
                so a re-trigger of the same pipeline records under its own run
                rather than colliding with a prior run (REQ-PIPELINE-047). When
                ``None`` it defaults to ``pipeline_id`` — the legacy single-run
                identity the engine uses when no explicit run_id is supplied.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        now = _now()
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO engine_node_executions
                        (pipeline_id, run_id, node_id, short_id, instance_index,
                         status, started_at)
                    VALUES (?, ?, ?, ?, ?, 'running', ?)
                    """,
                    (pipeline_id, effective_run_id, node_id, short_id, instance_index, now),
                )

    def record_node_complete(
        self,
        pipeline_id: str,
        node_id: str,
        output: str | None = None,
        session_id: str | None = None,
        instance_index: int = 0,
        *,
        run_id: str | None = None,
        executed: bool = True,
    ) -> None:
        """Record that a pipeline node completed successfully.

        A node that executed also closes the incidents it left open earlier
        (see :meth:`_close_recovered_incidents`).

        Args:
            pipeline_id: Pipeline this node belongs to.
            node_id: DAG node identifier.
            output: Optional output produced by the node (e.g. chosen branch key).
            session_id: Optional LLM session ID for ``shared`` context continuation.
            instance_index: Per-instance index (REQ-PIPELINE-012); defaults to 0.
            run_id: Run this execution belongs to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None``. Scopes the update to the row this
                run recorded via :meth:`record_node_start`.
            executed: ``False`` when the output was supplied and nothing ran, which
                proves nothing about an earlier failure and closes no incident.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        now = _now()
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    UPDATE engine_node_executions
                       SET status = 'complete', output = ?, session_id = ?, completed_at = ?
                     WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                       AND instance_index = ?
                    """,
                    (
                        output,
                        session_id,
                        now,
                        pipeline_id,
                        effective_run_id,
                        node_id,
                        instance_index,
                    ),
                )
                if executed:
                    self._close_recovered_incidents(
                        conn, pipeline_id, effective_run_id, node_id, instance_index
                    )

    def _close_recovered_incidents(
        self,
        conn: sqlite3.Connection,
        pipeline_id: str,
        run_id: str,
        node_id: str,
        instance_index: int,
    ) -> None:
        """Resolve the open incidents that this node's later success disproves.

        An incident is closed when the same node, at the same place in another run of the
        same registered pipeline or in a retried call of a sub-pipeline, started after the
        failure and then completed. A success within the failure's own run scope closes
        nothing, because it can be another branch of a fan-out. The
        registered pipeline comes from the ``runs`` table, because an engine pipeline id is
        shared by every project that uses the same pack; without a run row nothing closes.
        An incident with no node type was raised by an agent as a finding, not by a failure,
        so a success says nothing about it.
        """
        candidates = conn.execute(
            """
            SELECT id, run_id, pipeline_id, last_occurred_at FROM engine_incidents
             WHERE resolved = 0 AND node_id = ? AND run_id != ? AND node_type IS NOT NULL
            """,
            (node_id, run_id),
        ).fetchall()
        execution = conn.execute(
            """
            SELECT started_at FROM engine_node_executions
             WHERE pipeline_id = ? AND run_id = ? AND node_id = ? AND instance_index = ?
            """,
            (pipeline_id, run_id, node_id, instance_index),
        ).fetchone()
        if not candidates or execution is None or not self._has_table(conn, "runs"):
            return
        started_at = to_canonical_iso8601(datetime.fromisoformat(execution["started_at"]))
        engine_pipeline_id = strip_attempt_suffix(pipeline_id)
        root_run_id, _, scope = strip_attempt_suffix(run_id).partition("/")
        recovered: list[tuple[int]] = []
        for incident in candidates:
            incident_root, _, incident_scope = strip_attempt_suffix(incident["run_id"]).partition(
                "/"
            )
            if (
                incident_scope == scope
                and strip_attempt_suffix(incident["pipeline_id"]) == engine_pipeline_id
                and incident["last_occurred_at"] < started_at
                and self._same_registered_pipeline(conn, incident_root, root_run_id)
            ):
                recovered.append((incident["id"],))
        conn.executemany("UPDATE engine_incidents SET resolved = 1 WHERE id = ?", recovered)

    @staticmethod
    def _has_table(conn: sqlite3.Connection, name: str) -> bool:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)
        ).fetchone()
        return row is not None

    @staticmethod
    def _same_registered_pipeline(
        conn: sqlite3.Connection, first_run_id: str, second_run_id: str
    ) -> bool:
        row = conn.execute(
            """
            SELECT 1 FROM runs AS first JOIN runs AS second
                ON first.pipeline_id = second.pipeline_id
             WHERE first.id = ? AND second.id = ?
            """,
            (first_run_id, second_run_id),
        ).fetchone()
        return row is not None

    def record_node_failure(
        self,
        pipeline_id: str,
        node_id: str,
        error: str | None = None,
        instance_index: int = 0,
        *,
        run_id: str | None = None,
    ) -> None:
        """Record that a pipeline node failed.

        Args:
            pipeline_id: Pipeline this node belongs to.
            node_id: DAG node identifier.
            error: Optional error message or traceback excerpt.
            instance_index: Per-instance index (REQ-PIPELINE-012); defaults to 0.
            run_id: Run this execution belongs to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None``. Scopes the update to the row this
                run recorded via :meth:`record_node_start`.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        now = _now()
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    UPDATE engine_node_executions
                       SET status = 'failed', error = ?, completed_at = ?
                     WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                       AND instance_index = ?
                    """,
                    (error, now, pipeline_id, effective_run_id, node_id, instance_index),
                )

    def record_fan_out_instance(
        self,
        pipeline_id: str,
        node_id: str,
        instance_index: int,
        output: str,
        short_id: str | None = None,
        *,
        run_id: str | None = None,
    ) -> None:
        """Atomically persist a single fan-out instance as completed.

        Records a branch that is already complete (a store-level primitive; the
        engine's fan-out dispatch records the full branch lifecycle through
        :meth:`record_fan_out_branches_pending` and :meth:`set_fan_out_branch_status`
        in both concurrency modes). Each
        instance is created with ``status='complete'`` and the supplied scope
        value as its output, in one transaction so partial fan-out state never
        leaks to disk.

        Args:
            pipeline_id: Pipeline this fan-out belongs to.
            node_id: Fan-out node identifier — the storage key (UUID when the
                YAML declares ``uuid:``, otherwise the short ID).
            instance_index: Position of this instance in the ``items`` list
                (``0..N-1``).
            output: The scope value for this instance (the corresponding
                ``items`` element).
            short_id: Optional human-readable alias for the fan-out node
                (REQ-PIPELINE-029). ``None`` when ``node_id`` already IS the
                short ID.
            run_id: Run this fan-out belongs to, part of the row's unique key so
                a re-trigger re-spawns branches under a fresh run instead of
                colliding with a prior run's rows (REQ-PIPELINE-047). Defaults to
                ``pipeline_id`` when ``None``.

        REQ-EXTENSION-026 AC-001: an upsert rather than a bare `INSERT`, so a
        bounded retry whose region re-enters this fan-out node re-records the
        same (pipeline_id, run_id, node_id, instance_index) row instead of
        raising sqlite3.IntegrityError against the UNIQUE constraint -- this
        table is the transient "current status" projection the merge-gate
        counters read, not the durable per-attempt audit log that lives in
        `node_runs`.

        `ON CONFLICT ... DO UPDATE` rather than `INSERT OR REPLACE`: REPLACE
        deletes and re-inserts the row, so a second call for the same
        (node, instance) -- which a bounded retry re-entering this fan-out
        produces -- reset `started_at` to the later timestamp. The update
        leaves the first recording's `started_at` in place and names only the
        columns a completion is entitled to change. `error` and `session_id`
        are explicitly nulled because REPLACE cleared them as a side effect
        of re-inserting (neither is in the insert column list), and keeping a
        previous attempt's failure text or session id would be worse than
        clearing it.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        now = _now()
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO engine_node_executions
                        (pipeline_id, run_id, node_id, short_id, instance_index,
                         status, output, started_at, completed_at)
                    VALUES (?, ?, ?, ?, ?, 'complete', ?, ?, ?)
                    ON CONFLICT (pipeline_id, run_id, node_id, instance_index)
                    DO UPDATE SET
                        short_id = excluded.short_id,
                        status = excluded.status,
                        output = excluded.output,
                        completed_at = excluded.completed_at,
                        -- The replaced INSERT OR REPLACE cleared both (neither
                        -- is in the insert column list). Keeping them would
                        -- leave a retried instance carrying the previous
                        -- attempt's failure text, and let get_node_session_id
                        -- return a superseded session; a completion is
                        -- entitled to clear both.
                        error = NULL,
                        session_id = NULL
                    """,
                    (
                        pipeline_id,
                        effective_run_id,
                        node_id,
                        short_id,
                        instance_index,
                        output,
                        now,
                        now,
                    ),
                )

    def record_fan_out_branches_pending(
        self,
        pipeline_id: str,
        node_id: str,
        items: list[str],
        short_id: str | None = None,
        *,
        run_id: str | None = None,
    ) -> None:
        """Record every branch of a fan-out as ``pending`` in one transaction.

        A fan-out starts its branches one at a time (sequential) or up to its
        concurrency limit at once (parallel), so the branches that have not
        started are visible before the first one runs. The row's
        ``output`` carries the branch item, as a completed instance row does.
        Re-recording a branch (a bounded retry re-entering the fan-out) resets
        its row to ``pending`` and clears the previous attempt's error.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        now = _now()
        with self._lock:
            with self._connect() as conn:
                for index, item in enumerate(items):
                    conn.execute(
                        """
                        INSERT INTO engine_node_executions
                            (pipeline_id, run_id, node_id, short_id, instance_index,
                             status, output, started_at)
                        VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
                        ON CONFLICT (pipeline_id, run_id, node_id, instance_index)
                        DO UPDATE SET
                            short_id = excluded.short_id,
                            status = 'pending',
                            output = excluded.output,
                            started_at = excluded.started_at,
                            completed_at = NULL,
                            error = NULL,
                            session_id = NULL
                        """,
                        (pipeline_id, effective_run_id, node_id, short_id, index, item, now),
                    )

    def set_fan_out_branch_status(
        self,
        pipeline_id: str,
        node_id: str,
        instance_index: int,
        status: str,
        *,
        error: str | None = None,
        run_id: str | None = None,
    ) -> None:
        """Move one fan-out branch row (either concurrency mode) to *status*.

        ``running`` stamps ``started_at``; a terminal status (``complete``,
        ``failed`` or ``cancelled``) stamps ``completed_at`` and records *error*
        for a failure. ``cancelled`` is a parallel branch ended because a sibling
        failed under ``fail_fast``.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        now = _now()
        terminal = status in ("complete", "failed", "cancelled")
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    UPDATE engine_node_executions
                       SET status = ?,
                           error = ?,
                           started_at = CASE WHEN ? = 'running' THEN ? ELSE started_at END,
                           completed_at = ?
                     WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                       AND instance_index = ?
                    """,
                    (
                        status,
                        error,
                        status,
                        now,
                        now if terminal else None,
                        pipeline_id,
                        effective_run_id,
                        node_id,
                        instance_index,
                    ),
                )

    def mark_fan_out_branches_not_started(
        self,
        pipeline_id: str,
        node_id: str,
        from_index: int,
        *,
        run_id: str | None = None,
    ) -> int:
        """Mark every still-``pending`` branch from *from_index* on as ``not_started``.

        Called when ``fail_fast`` stops a fan-out (either concurrency mode): the
        branches that had not started never run. Returns the number of rows changed.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._lock:
            with self._connect() as conn:
                cursor = conn.execute(
                    """
                    UPDATE engine_node_executions
                       SET status = 'not_started'
                     WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                       AND instance_index >= ? AND status = 'pending'
                    """,
                    (pipeline_id, effective_run_id, node_id, from_index),
                )
        return cursor.rowcount

    def count_completed_instances(
        self, pipeline_id: str, node_id: str, *, run_id: str | None = None
    ) -> int:
        """Return the number of completed instance rows for a node in a run.

        Used by the merge-node synchronization barrier (REQ-PIPELINE-012) to
        decide when every upstream fan-out instance has reached ``complete``.

        Args:
            pipeline_id: Pipeline to query.
            node_id: Node identifier whose instances are being counted.
            run_id: Run to scope the count to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None`` so the merge gate counts only the
                branches of the run being evaluated.

        Returns:
            Count of rows with ``status='complete'`` for this node and run.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS n FROM engine_node_executions
                 WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                   AND status = 'complete'
                """,
                (pipeline_id, effective_run_id, node_id),
            ).fetchone()
        return int(row["n"])

    def count_instances(self, pipeline_id: str, node_id: str, *, run_id: str | None = None) -> int:
        """Return the total number of instance rows for a node in a run, any status.

        Used by the dynamic fan-out merge gate (REQ-PIPELINE-017) where the
        expected branch count is not known at startup: the merge waits until
        the fan-out has materialised at least one row before checking that
        every spawned instance is terminal.

        Args:
            pipeline_id: Pipeline to query.
            node_id: Node identifier whose instances are being counted.
            run_id: Run to scope the count to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None``.

        Returns:
            Total count of instance rows for this node and run.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS n FROM engine_node_executions
                 WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                """,
                (pipeline_id, effective_run_id, node_id),
            ).fetchone()
        return int(row["n"])

    def count_terminal_instances(
        self, pipeline_id: str, node_id: str, *, run_id: str | None = None
    ) -> int:
        """Return the number of instance rows in a terminal state for a run.

        Terminal status is ``complete``, ``failed``, ``cancelled`` or
        ``not_started``. Used together with
        :meth:`count_instances` by the merge-node gate (REQ-PIPELINE-017):
        merge proceeds once every spawned branch has reached a terminal
        state, regardless of the fan-out's policy.

        Args:
            pipeline_id: Pipeline to query.
            node_id: Node identifier whose instances are being counted.
            run_id: Run to scope the count to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None``.

        Returns:
            Count of rows with ``status IN ('complete', 'failed', 'cancelled',
            'not_started')``.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS n FROM engine_node_executions
                 WHERE pipeline_id = ?
                   AND run_id = ?
                   AND node_id = ?
                   AND status IN ('complete', 'failed', 'cancelled', 'not_started')
                """,
                (pipeline_id, effective_run_id, node_id),
            ).fetchone()
        return int(row["n"])

    def get_instance_rows(
        self, pipeline_id: str, node_id: str, *, run_id: str | None = None
    ) -> list[dict]:
        """Return all execution rows for a node in a run, ordered by ``instance_index``.

        Used by tests and observation tools to inspect per-instance state
        (REQ-PIPELINE-012). Returns an empty list when the node has not
        executed in the given run.

        Args:
            pipeline_id: Pipeline to query.
            node_id: Node identifier whose instance rows are being read.
            run_id: Run to scope the read to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None``.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM engine_node_executions
                 WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                 ORDER BY instance_index
                """,
                (pipeline_id, effective_run_id, node_id),
            ).fetchall()
        return [dict(row) for row in rows]

    def copy_node_state(
        self, pipeline_id: str, from_run_id: str, to_run_id: str, node_key: str
    ) -> int:
        """Copy one node's recorded state from one run scope into another (REQ-PIPELINE-134).

        A continuation takes over the result of a reused node: its execution
        rows (every attempt and fan-out instance, including the branch-qualified
        rows of a fan-out region) and every variable written under
        ``nodes.<node_key>.`` -- inputs, outputs and the per-branch scopes. The
        source scope is only read. Returns the number of variable rows copied.
        """
        copied = 0
        with self._lock:
            with self._connect() as conn:
                executions = conn.execute(
                    "SELECT * FROM engine_node_executions "
                    "WHERE pipeline_id = ? AND run_id = ? "
                    "AND (node_id = ? OR node_id LIKE ? ESCAPE '\\')",
                    (
                        pipeline_id,
                        from_run_id,
                        node_key,
                        _like_prefix_pattern(f"{node_key}.branches."),
                    ),
                ).fetchall()
                for row in executions:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO engine_node_executions
                            (pipeline_id, run_id, node_id, short_id, instance_index,
                             status, output, session_id, error, started_at, completed_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            pipeline_id,
                            to_run_id,
                            row["node_id"],
                            row["short_id"],
                            row["instance_index"],
                            row["status"],
                            row["output"],
                            row["session_id"],
                            row["error"],
                            row["started_at"],
                            row["completed_at"],
                        ),
                    )
                variables = conn.execute(
                    "SELECT scope, key, value, type FROM run_variables "
                    "WHERE run_id = ? AND scope LIKE ? ESCAPE '\\'",
                    (from_run_id, _like_prefix_pattern(f"nodes.{node_key}.")),
                ).fetchall()
                now = _now()
                for row in variables:
                    stored = self._stored_variable_value(
                        row["scope"], self._resolved_variable_value(row["value"])
                    )
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO run_variables
                            (run_id, scope, key, value, type, written_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (to_run_id, row["scope"], row["key"], stored, row["type"], now),
                    )
                    record_blob_reference(
                        conn,
                        variable_ref_owner(to_run_id),
                        f"{row['scope']}/{row['key']}",
                        stored,
                    )
                    copied += 1
        return copied

    def get_completed_node_ids(self, pipeline_id: str, *, run_id: str | None = None) -> set[str]:
        """Return the IDs of all nodes that completed successfully in a run.

        Used by the legacy execution loop to skip already-completed nodes on
        resume. A fan-out node is considered completed once at least one of its
        instances has reached ``complete``; partial fan-out resume is not yet
        supported, so the engine writes all instance rows atomically.

        Args:
            pipeline_id: Pipeline to query.
            run_id: Run to scope the query to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None`` so a re-trigger under a fresh run
                does not inherit a prior run's completions.

        Returns:
            Set of node ID strings with at least one ``status = 'complete'`` row
            in the given run.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT node_id FROM engine_node_executions
                 WHERE pipeline_id = ? AND run_id = ? AND status = 'complete'
                """,
                (pipeline_id, effective_run_id),
            ).fetchall()
        return {row["node_id"] for row in rows}

    def get_node_output(
        self,
        pipeline_id: str,
        node_id: str,
        *,
        run_id: str | None = None,
        instance_index: int | None = 0,
    ) -> str | None:
        """Return the output recorded for a completed node in a run, if any.

        Used on pipeline resume to restore agent_router-node branch decisions without
        re-executing the node. For nodes with multiple instances (fan-out)
        this returns the row at ``instance_index=0`` by default for backward
        compatibility; consumer activation does not depend on the value for
        non-agent_router producers.

        ``instance_index`` also discriminates a bounded retry's attempts
        (REQ-EXTENSION-026): attempt N writes its row at ``N - 1``. A caller
        resolving a retried node's current output must therefore ask for that
        attempt's index -- the engine's ``_resolve_node_output`` derives it
        from ``node_attempt`` -- because attempt 2's output does not live at
        index 0.

        Args:
            pipeline_id: Pipeline this node belongs to.
            node_id: DAG node identifier.
            run_id: Run to scope the read to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None``.
            instance_index: Per-instance/per-attempt row to read; defaults to 0.
                ``None`` reads the HIGHEST recorded index instead, which for a
                plain node means its latest bounded-retry attempt. Only safe
                for a caller that knows the node is not a fan-out, whose
                branch instances share this column: there the highest index is
                the last branch, not the latest attempt.

        Returns:
            Output string (e.g. chosen branch key), or ``None`` if not recorded.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            if instance_index is None:
                row = conn.execute(
                    """
                    SELECT output FROM engine_node_executions
                     WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                     ORDER BY instance_index DESC
                     LIMIT 1
                    """,
                    (pipeline_id, effective_run_id, node_id),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT output FROM engine_node_executions
                     WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                       AND instance_index = ?
                    """,
                    (pipeline_id, effective_run_id, node_id, instance_index),
                ).fetchone()
        if row is None:
            return None
        return row["output"]

    def get_node_completed_at(
        self, pipeline_id: str, node_id: str, *, run_id: str | None = None
    ) -> str | None:
        """Return the ``completed_at`` timestamp of a node's execution in a run, if any.

        Mirrors :meth:`get_node_session_id` (scoped to ``instance_index=0``);
        used to measure how long a shared/fork node's predecessor has sat idle
        before its session is resumed (REQ-PIPELINE-089).
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT completed_at FROM engine_node_executions
                 WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                   AND instance_index = 0
                """,
                (pipeline_id, effective_run_id, node_id),
            ).fetchone()
        if row is None:
            return None
        return row["completed_at"]

    def get_node_session_id(
        self, pipeline_id: str, node_id: str, *, run_id: str | None = None
    ) -> str | None:
        """Return the LLM session ID recorded for a completed node in a run, if any.

        Used to continue a shared context from the predecessor node. For
        fan-out nodes (which do not invoke an LLM) the value is always
        ``None``; the lookup is scoped to ``instance_index=0`` for
        backward-compatible single-instance semantics.

        Args:
            pipeline_id: Pipeline this node belongs to.
            node_id: DAG node identifier.
            run_id: Run to scope the read to (REQ-PIPELINE-047); defaults to
                ``pipeline_id`` when ``None``.

        Returns:
            Session ID string, or ``None`` if the node has no recorded session.
        """
        effective_run_id = run_id if run_id is not None else pipeline_id
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT session_id FROM engine_node_executions
                 WHERE pipeline_id = ? AND run_id = ? AND node_id = ?
                   AND instance_index = 0
                """,
                (pipeline_id, effective_run_id, node_id),
            ).fetchone()
        if row is None:
            return None
        return row["session_id"]
