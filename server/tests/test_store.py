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

import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from artalized_server.access import AccessLevel
from artalized_server.state import (
    HitLItem,
    HitLStatus,
    NodeMessage,
    PipelineRecord,
    PipelineStatus,
    Project,
    ProjectCollisionError,
    ThreadType,
)
from artalized_server.store import SQLiteStateStore, VariableSizeError


@pytest.fixture
def store(tmp_path):
    s = SQLiteStateStore(db_path=tmp_path / "state.db")
    s.open()
    yield s
    s.close()


def test_open_creates_schema(tmp_path):
    s = SQLiteStateStore(db_path=tmp_path / "state.db")
    s.open()
    assert (tmp_path / "state.db").exists()
    s.close()


def test_requires_open():
    s = SQLiteStateStore()
    with pytest.raises(RuntimeError, match="not open"):
        s.get_pipeline("any-id")


def test_open_sets_busy_timeout(tmp_path):
    """arch-003: a writer waiting on the WAL lock should get real headroom
    (30s) rather than the sqlite3 stdlib default (5s) before raising
    OperationalError, so real per-branch fan-out contention doesn't
    spuriously fail a write."""
    s = SQLiteStateStore(db_path=tmp_path / "state.db")
    s.open()
    try:
        busy_timeout_ms = s._conn.execute("PRAGMA busy_timeout").fetchone()[0]
    finally:
        s.close()

    assert busy_timeout_ms == 30_000


# ---------------------------------------------------------------------------
# run_variables store round-trip (REQ-PLATFORM-013 AC-001/AC-002, co-shipped
# with REQ-PIPELINE-033 AC-010).
#
# bug-024: server/src/store.py::SQLiteStateStore mirrors the identical
# accessors on pipeline/src/state.py::SQLiteStateStore against the same
# `run_variables` table (the deliberate "two-writer convention" documented
# on set_variable's docstring). This class mirrors the coverage
# pipeline/tests/test_state.py already has for the pipeline-side methods so
# a future divergence between the two mirrored implementations is caught
# directly, not only indirectly through the MCP tool layer (test_mcp.py).
# ---------------------------------------------------------------------------


class TestRunVariables:
    def test_variable_round_trip(self, store):
        store.set_variable("run-1", "nodes.consumer.input", "msg", "hello", "string")

        assert store.get_variable("run-1", "nodes.consumer.input", "msg") == "hello"

    def test_get_variable_returns_none_for_missing_key(self, store):
        assert store.get_variable("run-1", "nodes.absent.input", "msg") is None

    def test_variable_isolated_across_runs_and_scopes(self, store):
        store.set_variable("run-1", "nodes.n.input", "x", "value-a", "string")
        store.set_variable("run-1", "nodes.n.output", "x", "value-b", "string")
        store.set_variable("run-2", "nodes.n.input", "x", "value-a-run2", "string")

        assert store.get_variable("run-1", "nodes.n.input", "x") == "value-a"
        assert store.get_variable("run-1", "nodes.n.output", "x") == "value-b"
        assert store.get_variable("run-2", "nodes.n.input", "x") == "value-a-run2"

    def test_set_variable_upserts_same_triple(self, store):
        """AC-004: write_output UPSERT idempotency depends on this."""
        store.set_variable("run-1", "nodes.n.output", "score", "0.1", "number")
        store.set_variable("run-1", "nodes.n.output", "score", "0.9", "number")

        assert store.get_variable("run-1", "nodes.n.output", "score") == "0.9"

    @pytest.mark.parametrize(
        "value_type,value",
        [
            ("string", "hello"),
            ("number", "42"),
            ("boolean", "true"),
            ("enum", "approved"),
            ("object", '{"a": 1}'),
            ("list", "[1, 2, 3]"),
        ],
    )
    def test_variable_round_trip_per_type(self, store, value_type, value):
        """REQ-PLATFORM-013 AC-006: round-trip write/read of each supported type."""
        store.set_variable("run-1", "nodes.n.output", "k", value, value_type)

        assert store.get_variable("run-1", "nodes.n.output", "k") == value
        assert store.get_variable_type("run-1", "nodes.n.output", "k") == value_type

    def test_set_variable_rejects_oversize_value(self, store):
        """REQ-PLATFORM-013 AC-005: 1 MB cap, structured error naming run/scope/key/size."""
        oversize = "x" * (1_048_576 + 1)
        with pytest.raises(VariableSizeError) as exc_info:
            store.set_variable("run-1", "nodes.n.output", "big", oversize, "string")

        envelope = exc_info.value.envelope()
        assert envelope["code"] == "variable_value_too_large"
        assert envelope["run_id"] == "run-1"
        assert envelope["scope"] == "nodes.n.output"
        assert envelope["key"] == "big"
        assert envelope["observed_size"] == len(oversize)

    def test_list_variables_returns_all_keys_under_scope(self, store):
        store.set_variable("run-1", "nodes.n.output", "a", "1", "number")
        store.set_variable("run-1", "nodes.n.output", "b", "2", "number")
        store.set_variable("run-1", "nodes.other.output", "c", "3", "number")

        result = store.list_variables("run-1", "nodes.n.output")

        assert result == {"a": "1", "b": "2"}

    def test_list_variables_matches_shorter_prefix_across_scopes(self, store):
        """bug-025: REQ-PLATFORM-013 AC-002 names the parameter
        ``scope_prefix``, not ``scope`` -- a prefix shorter than a full scope
        enumerates every key across every scope it covers."""
        store.set_variable("run-1", "nodes.fanout.branches.0.output", "a", "1", "number")
        store.set_variable("run-1", "nodes.fanout.branches.1.output", "b", "2", "number")
        store.set_variable("run-1", "nodes.other.output", "c", "3", "number")

        result = store.list_variables("run-1", "nodes.fanout.branches.")

        assert result == {"a": "1", "b": "2"}

    def test_list_variables_escapes_like_wildcards_in_prefix(self, store):
        """A scope containing a literal ``%`` or ``_`` must not be treated as
        a SQL LIKE wildcard -- the prefix match stays literal."""
        store.set_variable("run-1", "nodes.a_b.output", "x", "1", "number")
        store.set_variable("run-1", "nodes.aXb.output", "y", "2", "number")

        result = store.list_variables("run-1", "nodes.a_b.output")

        assert result == {"x": "1"}


def test_save_and_get_pipeline(store):
    record = PipelineRecord.new("/workspace", ".artalized/pipelines/dev.yaml")
    store.save_pipeline(record)

    result = store.get_pipeline(record.id)

    assert result is not None
    assert result.id == record.id
    assert result.workspace_path == "/workspace"
    assert result.status == PipelineStatus.REGISTERED
    assert result.retry_count == 0


def test_get_pipeline_returns_none_for_unknown(store):
    assert store.get_pipeline("nonexistent") is None


def test_list_pipelines_empty(store):
    assert store.list_pipelines() == []


def test_list_pipelines_ordered_by_created_at_desc(store):
    first = PipelineRecord.new("/ws1", "pipeline.yaml")
    second = PipelineRecord.new("/ws2", "pipeline.yaml")
    store.save_pipeline(first)
    store.save_pipeline(second)

    results = store.list_pipelines()

    assert len(results) == 2
    assert results[0].id == second.id


def test_save_pipeline_updates_existing(store):
    record = PipelineRecord.new("/workspace", "pipeline.yaml")
    store.save_pipeline(record)

    record.status = PipelineStatus.RUNNING
    record.pid = 1234
    store.save_pipeline(record)

    result = store.get_pipeline(record.id)
    assert result.status == PipelineStatus.RUNNING
    assert result.pid == 1234


def test_pipeline_state_persists_across_reopen(tmp_path):
    record = PipelineRecord.new("/workspace", "pipeline.yaml")

    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    store.save_pipeline(record)
    store.close()

    store2 = SQLiteStateStore(db_path=tmp_path / "state.db")
    store2.open()
    result = store2.get_pipeline(record.id)
    store2.close()

    assert result is not None
    assert result.id == record.id


def test_save_and_get_hitl_item(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    item = HitLItem.new(pipeline.id, "Should we proceed with the refactor?")
    store.save_hitl_item(item)

    result = store.get_hitl_item(item.id)

    assert result is not None
    assert result.pipeline_id == pipeline.id
    assert result.content == "Should we proceed with the refactor?"
    assert result.status == HitLStatus.PENDING
    assert result.response is None


def test_list_pending_hitl_items(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    pending = HitLItem.new(pipeline.id, "pending question")
    surfaced = HitLItem.new(pipeline.id, "surfaced question")
    surfaced.status = HitLStatus.SURFACED

    store.save_hitl_item(pending)
    store.save_hitl_item(surfaced)

    results = store.list_pending_hitl_items()

    assert len(results) == 1
    assert results[0].id == pending.id


def test_list_open_hitl_items_for_run(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    open_a = HitLItem.new(pipeline.id, "turn a", run_id="run-1", node_run_id="nr-a")
    open_b = HitLItem.new(pipeline.id, "turn b", run_id="run-1", node_run_id="nr-b")
    other_run = HitLItem.new(pipeline.id, "other", run_id="run-2", node_run_id="nr-c")
    resolved = HitLItem.new(pipeline.id, "done", run_id="run-1", node_run_id="nr-d")
    resolved.status = HitLStatus.RESOLVED

    for item in (open_a, open_b, other_run, resolved):
        store.save_hitl_item(item)

    results = store.list_open_hitl_items_for_run("run-1")

    assert {item.id for item in results} == {open_a.id, open_b.id}


def test_list_open_hitl_items_for_run_empty_when_none_open(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    resolved = HitLItem.new(pipeline.id, "done", run_id="run-x", node_run_id="nr-x")
    resolved.status = HitLStatus.RESOLVED
    store.save_hitl_item(resolved)

    assert store.list_open_hitl_items_for_run("run-x") == []


def test_hitl_item_resolve(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    item = HitLItem.new(pipeline.id, "Approve deployment?")
    store.save_hitl_item(item)

    item.status = HitLStatus.RESOLVED
    item.response = "yes"
    store.save_hitl_item(item)

    result = store.get_hitl_item(item.id)
    assert result.status == HitLStatus.RESOLVED
    assert result.response == "yes"


def test_hitl_item_stores_and_retrieves_run_context(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    item = HitLItem.new(
        pipeline.id,
        "Approve?",
        run_id="run-abc",
        node_run_id="nr-abc",
        node_label="approve gate",
    )
    store.save_hitl_item(item)

    result = store.get_hitl_item(item.id)
    assert result.run_id == "run-abc"
    assert result.node_run_id == "nr-abc"
    assert result.node_label == "approve gate"


def test_hitl_item_round_trips_the_reprompt_flag(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)
    first = HitLItem.new(pipeline.id, "Approve?", run_id="r", node_run_id="n")
    reasked = HitLItem.new(
        pipeline.id, "Approve? (Invalid answer.)", run_id="r", node_run_id="n", turn_index=1
    )
    reasked.reprompt = True
    store.save_hitl_item(first)
    store.save_hitl_item(reasked)

    assert store.get_hitl_item(first.id).reprompt is False
    assert store.get_hitl_item(reasked.id).reprompt is True
    assert [item.reprompt for item in store.list_hitl_items_by_node_run("r", "n")] == [False, True]


def test_get_hitl_item_by_node_run_returns_correct_item(store):
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    item = HitLItem.new(
        pipeline.id,
        "Should we deploy?",
        run_id="run-x",
        node_run_id="nr-x",
    )
    store.save_hitl_item(item)

    result = store.get_hitl_item_by_node_run("run-x", "nr-x")
    assert result is not None
    assert result.id == item.id
    assert result.content == "Should we deploy?"


def test_get_hitl_item_by_node_run_returns_none_for_unknown(store):
    assert store.get_hitl_item_by_node_run("no-run", "no-nr") is None


def test_list_hitl_items_by_node_run_returns_all_turns_ordered(store):
    """REQ-UI-050 AC-016: every turn for a node run, oldest first."""
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)

    # Insert out of order to prove ordering is by turn_index, not insertion.
    turn1 = HitLItem.new(
        pipeline.id,
        "Second prompt",
        run_id="run-h",
        node_run_id="nr-h",
        turn_index=1,
    )
    turn1.response = "second reply"
    store.save_hitl_item(turn1)
    turn0 = HitLItem.new(
        pipeline.id,
        "First prompt",
        run_id="run-h",
        node_run_id="nr-h",
        turn_index=0,
    )
    turn0.response = "first reply"
    store.save_hitl_item(turn0)

    items = store.list_hitl_items_by_node_run("run-h", "nr-h")
    assert [i.turn_index for i in items] == [0, 1]
    assert items[0].content == "First prompt"
    assert items[0].response == "first reply"
    assert items[1].content == "Second prompt"


def test_list_hitl_items_by_node_run_returns_empty_for_unknown(store):
    assert store.list_hitl_items_by_node_run("no-run", "no-nr") == []


def test_hitl_items_migration_adds_columns_to_existing_table(tmp_path):
    import sqlite3

    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE hitl_items ("
        "  id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, content TEXT NOT NULL,"
        "  status TEXT NOT NULL DEFAULT 'pending', response TEXT,"
        "  created_at TEXT NOT NULL, updated_at TEXT NOT NULL"
        ")"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path=db_path)
    store.open()

    cols = {
        row[1] for row in store._require_open().execute("PRAGMA table_info(hitl_items)").fetchall()
    }
    assert "run_id" in cols
    assert "node_run_id" in cols
    assert "node_label" in cols
    assert "turn_index" in cols
    assert "content_blocks" in cols
    assert "reprompt" in cols
    store.close()


def test_hitl_migration_backfills_turn_index_to_zero(tmp_path):
    """AC-003: pre-existing hitl_items rows get turn_index=0 after schema migration."""
    import sqlite3

    db_path = tmp_path / "legacy_turn.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE hitl_items ("
        "  id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, content TEXT NOT NULL,"
        "  status TEXT NOT NULL DEFAULT 'pending', response TEXT,"
        "  created_at TEXT NOT NULL, updated_at TEXT NOT NULL,"
        "  run_id TEXT, node_run_id TEXT, node_label TEXT"
        ")"
    )
    conn.execute(
        "INSERT INTO hitl_items (id, pipeline_id, content, status, created_at, updated_at,"
        " run_id, node_run_id) VALUES ('old-1', 'pipe-1', 'Approve?', 'pending',"
        " '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 'run-old', 'nr-old')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path=db_path)
    store.open()

    item = store.get_hitl_item("old-1")
    assert item is not None
    assert item.turn_index == 0
    # REQ-SERVER-009: a pre-migration row has no content_blocks column at all;
    # it must reload as None, not an empty list or a JSON parse error.
    assert item.content_blocks is None

    cols = {
        row[1] for row in store._require_open().execute("PRAGMA table_info(hitl_items)").fetchall()
    }
    assert "turn_index" in cols

    store.close()


def test_projects_migration_adds_owner_id_to_existing_table(tmp_path):
    # REQ-SERVER-016 follow-on: legacy DBs created before owner_id existed
    # must have the column added on open so the UI agent-thread ownership
    # check has a field to read.
    import sqlite3

    db_path = tmp_path / "legacy_projects.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE projects ("
        "  id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,"
        "  workspace_path TEXT NOT NULL UNIQUE,"
        "  created_at TEXT NOT NULL, updated_at TEXT NOT NULL"
        ")"
    )
    # Seed a row with the legacy schema (no owner_id).
    conn.execute(
        "INSERT INTO projects (id, name, workspace_path, created_at, updated_at) "
        "VALUES ('p1', 'legacy', '/abs/legacy', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        cols = {
            row[1]
            for row in store._require_open().execute("PRAGMA table_info(projects)").fetchall()
        }
        assert "owner_id" in cols
        # Pre-existing row stays readable; owner_id is NULL.
        legacy = store.get_project("p1")
        assert legacy is not None
        assert legacy.owner_id is None
    finally:
        store.close()


def test_save_and_get_project(store):
    project = Project.new(name="demo", workspace_path="/abs/workspace")
    store.save_project(project)

    result = store.get_project(project.id)

    assert result is not None
    assert result.id == project.id
    assert result.name == "demo"
    assert result.workspace_path == "/abs/workspace"
    assert result.created_at == project.created_at
    assert result.updated_at == project.updated_at
    # The id must be a valid UUID string — callers rely on this contract to
    # distinguish project ids from human-chosen names.
    uuid.UUID(result.id)


def test_get_project_returns_none_for_unknown(store):
    assert store.get_project("nonexistent") is None


def test_list_projects_empty(store):
    assert store.list_projects() == []


def test_list_projects_ordered_by_created_at_asc(store):
    first = Project.new(name="first", workspace_path="/ws/first")
    second = Project.new(name="second", workspace_path="/ws/second")
    store.save_project(first)
    store.save_project(second)

    results = store.list_projects()

    assert [p.id for p in results] == [first.id, second.id]


def test_get_project_by_name(store):
    project = Project.new(name="lookup-me", workspace_path="/ws/lookup")
    store.save_project(project)

    assert store.get_project_by_name("lookup-me").id == project.id
    assert store.get_project_by_name("not-there") is None


def test_save_project_collision_on_name(store):
    first = Project.new(name="shared", workspace_path="/ws/first")
    second = Project.new(name="shared", workspace_path="/ws/second")
    store.save_project(first)

    with pytest.raises(ProjectCollisionError) as excinfo:
        store.save_project(second)

    assert excinfo.value.field == "name"
    assert excinfo.value.value == "shared"


def test_save_project_collision_on_workspace_path(store):
    first = Project.new(name="alpha", workspace_path="/ws/shared")
    second = Project.new(name="beta", workspace_path="/ws/shared")
    store.save_project(first)

    with pytest.raises(ProjectCollisionError) as excinfo:
        store.save_project(second)

    assert excinfo.value.field == "workspace_path"
    assert excinfo.value.value == "/ws/shared"


def test_save_project_same_id_updates_in_place(store):
    project = Project.new(name="rename-me", workspace_path="/ws/a")
    store.save_project(project)

    project.name = "renamed"
    store.save_project(project)

    result = store.get_project(project.id)
    assert result.name == "renamed"
    assert result.workspace_path == "/ws/a"


def test_projects_persist_across_reopen(tmp_path):
    project = Project.new(name="persistent", workspace_path="/ws/keep")

    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    store.save_project(project)
    store.close()

    reopened = SQLiteStateStore(db_path=tmp_path / "state.db")
    reopened.open()
    result = reopened.get_project(project.id)
    reopened.close()

    assert result is not None
    assert result.name == "persistent"
    assert result.workspace_path == "/ws/keep"


# ---------------------------------------------------------------------------
# REQ-SERVER-010: Per-node two-thread storage model
# ---------------------------------------------------------------------------


def _make_pipeline(store) -> PipelineRecord:
    record = PipelineRecord.new("/workspace", "pipeline.yaml")
    store.save_pipeline(record)
    return record


def test_node_message_schema_rejects_invalid_thread_type(store):
    import sqlite3 as _sqlite3

    pipeline = _make_pipeline(store)
    # The CHECK constraint is now `thread_type = 'agent'`, so any other value —
    # including the retired 'side_channel' — must be rejected.
    with pytest.raises(_sqlite3.IntegrityError):
        store._require_open().execute(
            """
            INSERT INTO node_messages
            (id, pipeline_id, node_label, thread_type, author_id, content, created_at)
            VALUES ('test-id', ?, 'review', 'side_channel', 'user-1', 'hello', '2026-01-01')
            """,
            (pipeline.id,),
        )


def test_save_and_list_node_message_roundtrip(store):
    pipeline = _make_pipeline(store)
    message = NodeMessage.new(
        pipeline_id=pipeline.id,
        node_label="review",
        thread_type=ThreadType.AGENT,
        author_id="user-abc",
        content="Agent thread comment",
    )

    store.save_node_message(message)
    results = store.list_node_messages(pipeline.id, "review", ThreadType.AGENT)

    assert len(results) == 1
    assert results[0].id == message.id
    assert results[0].pipeline_id == pipeline.id
    assert results[0].node_label == "review"
    assert results[0].thread_type == ThreadType.AGENT
    assert results[0].author_id == "user-abc"
    assert results[0].content == "Agent thread comment"
    assert results[0].created_at == message.created_at


def test_list_node_messages_empty_for_unknown_node(store):
    pipeline = _make_pipeline(store)
    results = store.list_node_messages(pipeline.id, "nonexistent", ThreadType.AGENT)
    assert results == []


def test_node_messages_ordered_by_created_at_asc(store):
    pipeline = _make_pipeline(store)
    first = NodeMessage.new(
        pipeline_id=pipeline.id,
        node_label="validate",
        thread_type=ThreadType.AGENT,
        author_id="user-1",
        content="first",
    )
    second = NodeMessage.new(
        pipeline_id=pipeline.id,
        node_label="validate",
        thread_type=ThreadType.AGENT,
        author_id="user-1",
        content="second",
    )
    store.save_node_message(first)
    store.save_node_message(second)

    results = store.list_node_messages(pipeline.id, "validate", ThreadType.AGENT)

    assert [m.id for m in results] == [first.id, second.id]


def test_node_messages_persist_across_reopen(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    pipeline = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(pipeline)
    message = NodeMessage.new(
        pipeline_id=pipeline.id,
        node_label="nodes",
        thread_type=ThreadType.AGENT,
        author_id="user-x",
        content="audit trail",
    )
    store.save_node_message(message)
    store.close()

    reopened = SQLiteStateStore(db_path=tmp_path / "state.db")
    reopened.open()
    results = reopened.list_node_messages(pipeline.id, "nodes", ThreadType.AGENT)
    reopened.close()

    assert len(results) == 1
    assert results[0].content == "audit trail"


# ---------------------------------------------------------------------------
# TC-003 (partial): audit_events persistence (REQ-SERVER-011 AC-003/AC-004)
# ---------------------------------------------------------------------------


class TestAuditEvents:
    def test_list_audit_events_empty(self, store):
        assert store.list_audit_events() == []

    @staticmethod
    def _save(store, event_id, event_type, timestamp):
        from artalized_server.state import AuditEvent

        store.save_audit_event(
            AuditEvent(
                id=event_id,
                event_type=event_type,
                timestamp=timestamp,
                caller_identity=None,
                client_kind="server",
                source_endpoint=None,
                code=None,
                node_id=None,
                requested_resource=None,
            )
        )

    def test_list_filters_by_event_type(self, store):
        self._save(store, "a", "auth_mode.startup", "2026-01-01T00:00:00+00:00")
        self._save(store, "b", "agent_thread.write_allowed", "2026-01-02T00:00:00+00:00")
        results = store.list_audit_events(event_type="agent_thread.write_allowed")
        assert [e.id for e in results] == ["b"]

    def test_list_since_keeps_events_at_or_after_bound(self, store):
        self._save(store, "old", "auth_mode.startup", "2026-01-01T00:00:00+00:00")
        self._save(store, "edge", "auth_mode.startup", "2026-03-01T00:00:00+00:00")
        self._save(store, "new", "auth_mode.startup", "2026-06-01T00:00:00+00:00")
        results = store.list_audit_events(since="2026-03-01T00:00:00+00:00")
        assert [e.id for e in results] == ["edge", "new"]

    def test_list_since_compares_chronologically_not_lexically(self, store):
        # A bound with a non-UTC offset must compare by instant, not by string.
        self._save(store, "utc", "auth_mode.startup", "2026-01-01T10:00:00+00:00")
        # 2026-01-01T09:00:00+02:00 == 07:00:00Z, which is before the bound below.
        self._save(store, "plus2", "auth_mode.startup", "2026-01-01T09:00:00+02:00")
        results = store.list_audit_events(since="2026-01-01T08:00:00+00:00")
        assert [e.id for e in results] == ["utc"]

    def test_list_since_invalid_bound_returns_all(self, store):
        self._save(store, "a", "auth_mode.startup", "2026-01-01T00:00:00+00:00")
        results = store.list_audit_events(since="garbage")
        assert [e.id for e in results] == ["a"]

    def test_get_audit_event_returns_event(self, store):
        self._save(store, "evt", "auth_mode.startup", "2026-01-01T00:00:00+00:00")
        event = store.get_audit_event("evt")
        assert event is not None
        assert event.id == "evt"

    def test_get_audit_event_unknown_returns_none(self, store):
        assert store.get_audit_event("nope") is None

    def test_save_persists_canonical_timestamp(self, store):
        # bug-001/arch-001: the store normalizes every audit timestamp to the
        # canonical Z-suffixed, fixed-microsecond form on write so the indexed
        # SQL `since` bound compares chronologically, not lexicographically.
        self._save(store, "evt", "auth_mode.startup", "2026-01-01T00:00:00+00:00")
        event = store.get_audit_event("evt")
        assert event is not None
        assert event.timestamp == "2026-01-01T00:00:00.000000Z"

    def test_list_since_tz_naive_date_only_bound_filters(self, store):
        # bug-001 regression: a tz-naive date-only --since must filter, not raise
        # a naive-vs-aware datetime comparison TypeError.
        self._save(store, "before", "auth_mode.startup", "2026-07-09T23:59:00+00:00")
        self._save(store, "after", "auth_mode.startup", "2026-07-10T00:00:01+00:00")
        results = store.list_audit_events(since="2026-07-10")
        assert [e.id for e in results] == ["after"]

    def test_list_since_tz_naive_datetime_bound_filters(self, store):
        # bug-001 regression: a tz-naive datetime --since (no offset) is treated
        # as UTC and filters without raising.
        self._save(store, "before", "auth_mode.startup", "2026-07-09T12:00:00+00:00")
        self._save(store, "after", "auth_mode.startup", "2026-07-10T12:00:00+00:00")
        results = store.list_audit_events(since="2026-07-10T00:00:00")
        assert [e.id for e in results] == ["after"]

    def test_list_caps_results_to_most_recent_limit(self, store):
        # arch-001: the read is bounded to the most recent N matching events,
        # returned in ascending chronological order.
        for day in range(1, 6):
            self._save(
                store,
                f"e{day}",
                "auth_mode.startup",
                f"2026-01-0{day}T00:00:00+00:00",
            )
        results = store.list_audit_events(limit=3)
        assert [e.id for e in results] == ["e3", "e4", "e5"]

    def test_list_page_reports_total_and_truncation(self, store):
        # arch-003: the page pairs the capped list with the full match count so a
        # caller can tell older matches were dropped rather than assume the cap
        # was the whole set.
        for day in range(1, 6):
            self._save(
                store,
                f"e{day}",
                "auth_mode.startup",
                f"2026-01-0{day}T00:00:00+00:00",
            )
        page = store.list_audit_events_page(limit=3)
        assert [e.id for e in page.events] == ["e3", "e4", "e5"]
        assert page.total == 5
        assert page.limit == 3
        assert page.truncated is True

    def test_list_page_not_truncated_within_limit(self, store):
        self._save(store, "a", "auth_mode.startup", "2026-01-01T00:00:00+00:00")
        self._save(store, "b", "auth_mode.startup", "2026-01-02T00:00:00+00:00")
        page = store.list_audit_events_page(limit=5)
        assert [e.id for e in page.events] == ["a", "b"]
        assert page.total == 2
        assert page.truncated is False

    def test_count_respects_event_type_and_since_filters(self, store):
        self._save(store, "old", "auth_mode.startup", "2026-01-01T00:00:00+00:00")
        self._save(store, "new", "auth_mode.startup", "2026-06-01T00:00:00+00:00")
        self._save(store, "other", "agent_thread.write_denied", "2026-06-02T00:00:00+00:00")
        assert store.count_audit_events() == 3
        assert store.count_audit_events(event_type="auth_mode.startup") == 2
        assert store.count_audit_events(since="2026-03-01T00:00:00+00:00") == 2


# ---------------------------------------------------------------------------
# arch-002: the startup audit-timestamp backfill must be a bounded, cheap no-op
# on an already-canonical table (not an every-startup full-table read).
# ---------------------------------------------------------------------------


def test_backfill_rewrites_legacy_offset_timestamp(tmp_path):
    from artalized_server.store import _backfill_canonical_audit_timestamps

    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    conn = store._require_open()
    conn.execute(
        "INSERT INTO audit_events (id, event_type, timestamp, client_kind) "
        "VALUES ('legacy', 'auth_mode.startup', '2026-01-01T00:00:00+00:00', 'server')"
    )
    conn.commit()
    rewritten = _backfill_canonical_audit_timestamps(conn)
    conn.commit()
    assert rewritten == 1
    row = conn.execute("SELECT timestamp FROM audit_events WHERE id = 'legacy'").fetchone()
    assert row["timestamp"] == "2026-01-01T00:00:00.000000Z"
    store.close()


def test_backfill_does_no_per_row_work_on_canonical_table(tmp_path, monkeypatch):
    # arch-002 regression: on a fully-migrated (canonical) table the backfill
    # must load no row into Python and rewrite nothing -- the `NOT LIKE '%Z'`
    # predicate excludes every already-canonical row, so canonicalization is
    # never invoked per row and no UPDATE fires.
    import artalized_server.store as store_mod

    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    # Seed through the canonical write path *before* installing the spy.
    TestAuditEvents._save(store, "e1", "auth_mode.startup", "2026-01-01T00:00:00+00:00")

    calls: list[str] = []
    real = store_mod.canonicalize_timestamp_text

    def _spy(value):
        calls.append(value)
        return real(value)

    monkeypatch.setattr(store_mod, "canonicalize_timestamp_text", _spy)
    rewritten = store_mod._backfill_canonical_audit_timestamps(store._require_open())
    assert rewritten == 0
    assert calls == []
    store.close()


# ---------------------------------------------------------------------------
# REQ-PIPELINE-048: HITL dialog lifecycle methods
# ---------------------------------------------------------------------------


def _seed_pipeline(store: SQLiteStateStore, pipeline_id: str) -> None:
    from artalized_server.state import utcnow

    now = utcnow()
    store.save_pipeline(
        PipelineRecord(
            id=pipeline_id,
            workspace_path="/tmp/ws",
            pipeline_config="{}",
            status=PipelineStatus.RUNNING,
            retry_count=0,
            max_retries=0,
            last_error=None,
            pid=None,
            scheduled_at=None,
            created_at=now,
            updated_at=now,
        )
    )


class TestHitlDialogLifecycle:
    def test_create_assigns_monotonic_turn_index_per_node_run(self, store):
        _seed_pipeline(store, "pipe-1")
        first = store.create_hitl_dialog_item(
            pipeline_id="pipe-1",
            content="Q1",
            run_id="run-1",
            node_run_id="nr-1",
            node_label="Q1",
        )
        second = store.create_hitl_dialog_item(
            pipeline_id="pipe-1",
            content="Q2",
            run_id="run-1",
            node_run_id="nr-1",
            node_label="Q2",
        )
        # A different node-run restarts the turn counter.
        other = store.create_hitl_dialog_item(
            pipeline_id="pipe-1",
            content="Q3",
            run_id="run-1",
            node_run_id="nr-2",
            node_label="Q3",
        )

        conn = store._require_open()
        rows = {
            r["id"]: r["turn_index"]
            for r in conn.execute("SELECT id, turn_index FROM hitl_items").fetchall()
        }
        assert rows[first] == 0
        assert rows[second] == 1
        assert rows[other] == 0

    def test_get_resolution_readback_and_unknown(self, store):
        _seed_pipeline(store, "pipe-1")
        item_id = store.create_hitl_dialog_item(
            pipeline_id="pipe-1",
            content="Q",
            run_id="run-1",
            node_run_id="nr-1",
            node_label="Q",
        )
        assert store.get_hitl_item_resolution(item_id) == ("pending", None)

        conn = store._require_open()
        conn.execute(
            "UPDATE hitl_items SET status = 'resolved', response = 'yes' WHERE id = ?",
            (item_id,),
        )
        conn.commit()
        assert store.get_hitl_item_resolution(item_id) == ("resolved", "yes")
        assert store.get_hitl_item_resolution("missing") is None


class TestNodeRunStatusMethods:
    @pytest.fixture
    def node_run_store(self, tmp_path):
        from artalized_server.run_monitor import RunMonitorStore
        from artalized_server.state import utcnow

        db_path = tmp_path / "state.db"
        RunMonitorStore(db_path=db_path)
        s = SQLiteStateStore(db_path=db_path)
        s.open()
        conn = s._require_open()
        conn.execute("PRAGMA foreign_keys = OFF")
        now = utcnow()
        conn.execute(
            "INSERT INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
            "VALUES ('snap-1', 'pipe-1', '[]', '[]', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, "
            "max_concurrent_runs, on_cap_reached, created_at) "
            "VALUES ('branch-1', 'pipe-1', 'main', 1, 'queue', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
            "trigger_source, dag_snapshot_id, status, start_timestamp) "
            "VALUES ('run-1', 'pipe-1', 'branch-1', 1, 'api', 'snap-1', 'running', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES ('nr-1', 'run-1', 'agent', 'running', ?)",
            (now,),
        )
        conn.commit()
        yield s
        s.close()

    def test_get_node_run_run_id(self, node_run_store):
        assert node_run_store.get_node_run_run_id("nr-1") == "run-1"
        assert node_run_store.get_node_run_run_id("missing") is None

    def test_get_node_run_pipeline_id(self, node_run_store):
        # Resolves the FK-valid pipelines.id via node_run -> run.
        assert node_run_store.get_node_run_pipeline_id("nr-1") == "pipe-1"
        assert node_run_store.get_node_run_pipeline_id("missing") is None

    def test_update_node_run_status(self, node_run_store):
        assert node_run_store.update_node_run_status("nr-1", "hitl_needed") is True
        conn = node_run_store._require_open()
        row = conn.execute("SELECT status FROM node_runs WHERE id = 'nr-1'").fetchone()
        assert row["status"] == "hitl_needed"
        # Unknown node-run changes nothing.
        assert node_run_store.update_node_run_status("missing", "running") is False


# ----------------------------------------------------------------------
# Per-project allowlist with access-level metadata (REQ-SERVER-013)
# ----------------------------------------------------------------------


class TestAllowlistEntries:
    def test_add_entry_defaults_to_read_only(self, store):
        entry = store.add_allowlist_entry("proj-1", "alice@example.com")
        assert entry.project_id == "proj-1"
        assert entry.email == "alice@example.com"
        assert entry.subject is None
        assert entry.access == "read-only"
        assert entry.added_at

    def test_add_is_idempotent_and_preserves_access(self, store):
        store.add_allowlist_entry("proj-1", "alice@example.com")
        store.set_allowlist_access("proj-1", "alice@example.com", AccessLevel.READ_WRITE)
        # Re-adding must not demote a promoted participant.
        re_added = store.add_allowlist_entry("proj-1", "alice@example.com")
        assert re_added.access == "read-write"
        assert len(store.list_allowlist_entries("proj-1")) == 1

    def test_remove_entry(self, store):
        store.add_allowlist_entry("proj-1", "alice@example.com")
        assert store.remove_allowlist_entry("proj-1", "alice@example.com") is True
        assert store.list_allowlist_entries("proj-1") == []

    def test_remove_missing_entry_is_idempotent(self, store):
        assert store.remove_allowlist_entry("proj-1", "ghost@example.com") is False

    def test_list_surfaces_access(self, store):
        store.add_allowlist_entry("proj-1", "alice@example.com")
        store.add_allowlist_entry("proj-1", "bob@example.com")
        store.set_allowlist_access("proj-1", "bob@example.com", AccessLevel.READ_WRITE)
        entries = {e.email: e.access for e in store.list_allowlist_entries("proj-1")}
        assert entries == {
            "alice@example.com": "read-only",
            "bob@example.com": "read-write",
        }

    def test_list_is_project_scoped(self, store):
        store.add_allowlist_entry("proj-1", "alice@example.com")
        store.add_allowlist_entry("proj-2", "carol@example.com")
        assert [e.email for e in store.list_allowlist_entries("proj-1")] == ["alice@example.com"]

    def test_set_access_flips_value(self, store):
        store.add_allowlist_entry("proj-1", "alice@example.com")
        assert (
            store.set_allowlist_access("proj-1", "alice@example.com", AccessLevel.READ_WRITE)
            is True
        )
        entry = store.get_allowlist_entry("proj-1", "alice@example.com")
        assert entry is not None and entry.access == "read-write"

    def test_set_access_on_missing_entry_returns_false(self, store):
        assert (
            store.set_allowlist_access("proj-1", "ghost@example.com", AccessLevel.READ_WRITE)
            is False
        )


class TestWorkspaceSettings:
    def test_default_multi_user_write_is_false(self, store):
        assert store.get_multi_user_write() is False

    def test_set_multi_user_write_round_trips(self, store):
        store.set_multi_user_write(True)
        assert store.get_multi_user_write() is True
        store.set_multi_user_write(False)
        assert store.get_multi_user_write() is False


# REQ-SERVER-027: registrant identity + quarantine persistence and migration.


def test_save_and_get_pipeline_round_trips_registrant_identity(store):
    record = PipelineRecord.new(
        "/ws",
        "pipeline.yaml",
        registrant_subject="sub-123",
        registrant_email="dev@example.com",
        registrant_via_localhost=True,
    )
    store.save_pipeline(record)

    result = store.get_pipeline(record.id)

    assert result.registrant_subject == "sub-123"
    assert result.registrant_email == "dev@example.com"
    assert result.registrant_via_localhost is True
    assert result.quarantined is False


def test_save_and_get_pipeline_round_trips_quarantine_flag(store):
    record = PipelineRecord.new("/ws", "pipeline.yaml")
    record.quarantined = True
    store.save_pipeline(record)

    result = store.get_pipeline(record.id)

    assert result.quarantined is True


def test_pipelines_migration_adds_columns_to_existing_table(tmp_path):
    import sqlite3

    db_path = tmp_path / "legacy_pipelines.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE pipelines ("
        "  id TEXT PRIMARY KEY, workspace_path TEXT NOT NULL, pipeline_config TEXT NOT NULL,"
        "  status TEXT NOT NULL DEFAULT 'registered', retry_count INTEGER NOT NULL DEFAULT 0,"
        "  max_retries INTEGER NOT NULL DEFAULT 3, last_error TEXT, pid INTEGER,"
        "  scheduled_at TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL"
        ")"
    )
    conn.execute(
        "INSERT INTO pipelines (id, workspace_path, pipeline_config, status, retry_count,"
        " max_retries, created_at, updated_at) VALUES"
        " ('legacy-1', '/ws', 'p.yaml', 'registered', 0, 3, 'now', 'now')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path=db_path)
    store.open()

    cols = {
        row[1] for row in store._require_open().execute("PRAGMA table_info(pipelines)").fetchall()
    }
    assert {
        "registrant_subject",
        "registrant_email",
        "registrant_via_localhost",
        "quarantined",
    } <= cols

    # Pre-existing rows are grandfathered as owner-trust (via_localhost=1) and
    # not quarantined, so an upgrade does not lock out existing pipelines.
    legacy = store.get_pipeline("legacy-1")
    assert legacy.registrant_via_localhost is True
    assert legacy.quarantined is False
    assert legacy.registrant_subject is None
    # A row predating pack provenance (REQ-SERVER-033) is read as "not known to
    # come from a pack" -- NULL, not an invented pack name.
    assert "pack" in cols
    assert legacy.pack is None
    store.close()


def test_pipeline_pack_survives_a_reopen(tmp_path):
    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    from artalized_server.state import PipelineRecord

    record = PipelineRecord.new("/ws", "p.yaml", pack="artalized/demo")
    store.save_pipeline(record)
    store.close()

    reopened = SQLiteStateStore(db_path=db_path)
    reopened.open()
    try:
        assert reopened.get_pipeline(record.id).pack == "artalized/demo"
    finally:
        reopened.close()


# arch-004: a pipelines row registered under the pre-authored/fetched-split literal
# path convention is invisible to pack reconciliation and unresolvable at run time,
# because a first-party pack is never copied into `.artalized/packs/` under the
# current layout. `_migrate_pack_pipeline_config_addresses` rewrites the stored
# value to the pack-address form, in place, preserving the row's
# id/history rather than minting a fresh registration.
#
# It is a one-shot migration gated on `PRAGMA user_version`, so these tests
# fabricate their legacy rows through the *current* code (which stamps the
# marker as soon as it opens a database) and then clear the marker to represent
# what they are actually testing: a database written before the migration
# existed.


def _mark_database_unmigrated(db_path) -> None:
    """Clear the schema-version marker so the one-shot data migration runs again.

    A pre-upgrade database carries `user_version = 0` because nothing ever
    stamped it. A database these tests just created through the current code
    carries the current marker, so it has to be reset for the legacy rows they
    fabricate to be seen.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("PRAGMA user_version = 0")
        conn.commit()
    finally:
        conn.close()


def test_pack_pipeline_config_migration_rewrites_pre_split_literal_path(tmp_path, monkeypatch):
    """A stale literal `pipeline_config` is rewritten and becomes triggerable again.

    Proves both halves the finding asked for: the stored value changes, and the
    rewritten value actually resolves to the real pipeline file through the
    platform pack layer (`pipeline_yaml_path`, the same resolution
    `subprocess_pipeline_fn` and `_reconcile_pack_pipelines` use) -- not merely a
    string comparison. Before the migration, the legacy literal path resolves
    nowhere: nothing is ever copied into `.artalized/packs/` for a first-party
    pack under the current layout, reproducing the exact "pipeline file not
    found" symptom arch-004 reports.
    """
    from artalized_server import pack_resolution as server_resolution
    from artalized_server.pack_resolution import pipeline_yaml_path
    from artalized_server.state import PipelineRecord

    source = tmp_path / "platform" / "packs"
    (source / "atlas" / "pipelines").mkdir(parents=True)
    platform_pipeline = source / "atlas" / "pipelines" / "team-bootstrap.yaml"
    platform_pipeline.write_text("pipeline: {}\n")
    monkeypatch.setenv(server_resolution.PACK_SOURCE_ENV_VAR, str(source))

    workspace = tmp_path / "ws"
    workspace.mkdir()
    legacy_config = ".artalized/packs/atlas/pipelines/team-bootstrap.yaml"

    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    record = PipelineRecord.new(str(workspace), legacy_config, pack="atlas")
    store.save_pipeline(record)
    store.close()
    _mark_database_unmigrated(db_path)

    # Pre-migration: the literal path resolves nowhere -- the untriggerable
    # state the finding reports.
    assert pipeline_yaml_path(workspace, legacy_config) == workspace / legacy_config
    assert not (workspace / legacy_config).exists()

    reopened = SQLiteStateStore(db_path=db_path)
    reopened.open()
    try:
        migrated = reopened.get_pipeline(record.id)
        assert migrated.id == record.id
        assert migrated.pipeline_config == "atlas:pipelines/team-bootstrap.yaml"
        assert pipeline_yaml_path(workspace, migrated.pipeline_config) == platform_pipeline
    finally:
        reopened.close()


def test_pack_pipeline_config_migration_is_idempotent_and_scoped_to_own_pack(tmp_path):
    """A second `open()` is a no-op, and an unrelated row is never touched.

    Guards the two ways an overly-loose migration could misfire: re-running it
    against an already-rewritten (colon-form) row, and matching a literal path
    that happens to embed a pack name other than the row's own `pack` column.
    """
    from artalized_server.state import PipelineRecord

    workspace_path = "/ws"
    already_rewritten = "atlas:pipelines/team-bootstrap.yaml"
    mismatched_pack_literal = ".artalized/packs/atlas/pipelines/other.yaml"

    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    current = PipelineRecord.new(workspace_path, already_rewritten, pack="atlas")
    store.save_pipeline(current)
    # `pack` names a different pack than the one embedded in the literal path --
    # never a shape `list_pack_pipeline_configs` would have produced for this
    # row, so it must be left exactly as registered.
    mismatched = PipelineRecord.new(workspace_path, mismatched_pack_literal, pack="other-pack")
    store.save_pipeline(mismatched)
    store.close()
    _mark_database_unmigrated(db_path)

    reopened = SQLiteStateStore(db_path=db_path)
    reopened.open()
    try:
        assert reopened.get_pipeline(current.id).pipeline_config == already_rewritten
        assert reopened.get_pipeline(mismatched.id).pipeline_config == mismatched_pack_literal
    finally:
        reopened.close()


def test_pack_pipeline_config_migration_retires_itself_after_one_sweep(tmp_path):
    """The one-shot data migration is gated, not re-scanned on every `open()`.

    It can only ever match on the first start after an upgrade, so paying a
    full `pipelines` scan on every subsequent one is pure cost. The marker is
    what retires it: an opened database is stamped, and a stamped database
    short-circuits before any query. Observed through the marker and through
    the migration declining to rewrite a legacy row planted after the stamp --
    a state production cannot reach (nothing writes literal paths any more),
    used here as the only observable proof the scan did not run.
    """
    from artalized_server.state import PipelineRecord
    from artalized_server.store import _SCHEMA_VERSION_PACK_ADDRESS_MIGRATION

    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        stamped = store._conn.execute("PRAGMA user_version").fetchone()[0]
    finally:
        store.close()

    assert stamped == _SCHEMA_VERSION_PACK_ADDRESS_MIGRATION

    planted = ".artalized/packs/atlas/pipelines/team-bootstrap.yaml"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    record = PipelineRecord.new("/ws", planted, pack="atlas")
    store.save_pipeline(record)
    store.close()

    reopened = SQLiteStateStore(db_path=db_path)
    reopened.open()
    try:
        assert reopened.get_pipeline(record.id).pipeline_config == planted
    finally:
        reopened.close()


def test_projects_migration_defaults_legacy_rows_to_tracked(tmp_path):
    import sqlite3

    db_path = tmp_path / "legacy_ignore_mode.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE projects ("
        "  id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,"
        "  workspace_path TEXT NOT NULL UNIQUE,"
        "  created_at TEXT NOT NULL, updated_at TEXT NOT NULL, owner_id TEXT"
        ")"
    )
    conn.execute(
        "INSERT INTO projects (id, name, workspace_path, created_at, updated_at) "
        "VALUES ('p1', 'legacy', '/abs/legacy', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        assert store.get_project("p1").ignore_mode == "tracked"
    finally:
        store.close()


def test_save_project_never_switches_ignore_mode(store):
    import dataclasses

    project = Project.new(name="demo", workspace_path="/abs/workspace", ignore_mode="local-exclude")
    store.save_project(project)
    store.save_project(dataclasses.replace(project, ignore_mode="tracked", name="renamed"))

    saved = store.get_project(project.id)
    assert saved.name == "renamed"
    assert saved.ignore_mode == "local-exclude"


def test_projects_migration_backfills_default_config_root(tmp_path):
    import sqlite3

    db_path = tmp_path / "legacy_config_root.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE projects ("
        "  id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,"
        "  workspace_path TEXT NOT NULL UNIQUE,"
        "  created_at TEXT NOT NULL, updated_at TEXT NOT NULL, owner_id TEXT"
        ")"
    )
    conn.execute(
        "INSERT INTO projects (id, name, workspace_path, created_at, updated_at) "
        "VALUES ('p1', 'legacy', '/abs/legacy', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        assert store.get_project("p1").config_root == "/abs/legacy/.artalized"
    finally:
        store.close()


def test_save_project_persists_and_never_switches_config_root(store):
    import dataclasses

    project = Project.new(
        name="demo", workspace_path="/abs/workspace", config_root="/abs/cfg", ignore_mode="external"
    )
    store.save_project(project)
    store.save_project(dataclasses.replace(project, config_root="/abs/other"))

    assert store.get_project(project.id).config_root == "/abs/cfg"


def test_concurrent_reads_each_get_their_own_row(store):
    """The API reads through one connection from many threads at once; a shared prepared
    statement would raise InterfaceError or return the row another thread asked for."""
    records = [
        PipelineRecord.new(workspace_path=f"/abs/workspace-{number}", pipeline_config="p.yaml")
        for number in range(8)
    ]
    for record in records:
        store.save_pipeline(record)

    def read_repeatedly(record: PipelineRecord) -> set[str]:
        return {store.get_pipeline(record.id).id for _ in range(1000)}

    with ThreadPoolExecutor(len(records)) as threads:
        found = list(threads.map(read_repeatedly, records))

    assert found == [{record.id} for record in records]


def test_a_column_another_process_adds_first_is_not_an_error(tmp_path, monkeypatch):
    """Parallel nodes open the state database at the same time, each in its own process."""
    import artalized_server.store as store_mod

    path = tmp_path / "state.db"
    ours, theirs = sqlite3.connect(path), sqlite3.connect(path)
    ours.execute("CREATE TABLE things (id TEXT)")
    ours.commit()
    column_names = store_mod._column_names
    reads = []

    def read_before_the_other_process(connection, table):
        names = column_names(connection, table)
        if not reads:
            theirs.execute("ALTER TABLE things ADD COLUMN note TEXT")
            theirs.commit()
        reads.append(names)
        return names

    monkeypatch.setattr(store_mod, "_column_names", read_before_the_other_process)
    try:
        store_mod._add_column_if_missing(ours, "things", "note", "TEXT")
        assert column_names(ours, "things") == {"id", "note"}
        with pytest.raises(sqlite3.OperationalError):
            store_mod._add_column_if_missing(ours, "absent", "note", "TEXT")
    finally:
        ours.close()
        theirs.close()
