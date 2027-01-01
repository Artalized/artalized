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
"""REQ-PIPELINE-111 task-02: usage scope, prefix component and transcript storage."""

from __future__ import annotations

import sqlite3

import pytest

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.offered_context import OfferedContext

_SCOPE_COLUMNS = {
    "session_id",
    "resumed_session_id",
    "session_input_tokens",
    "session_output_tokens",
    "session_cache_creation_tokens",
    "session_cache_read_tokens",
    "session_thinking_tokens",
    "session_cost",
    "reported_cost_scope",
}
_PREFIX_COLUMNS = {
    "prefix_assistant_base_tokens",
    "prefix_mcp_tool_schema_tokens",
    "prefix_instruction_file_tokens",
    "prefix_listing_tokens",
    "prefix_node_prompt_tokens",
    "prefix_unattributed_tokens",
}


def _columns(db_path, table):
    conn = sqlite3.connect(db_path)
    try:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    finally:
        conn.close()


def _setup(tmp_path, blob_threshold_bytes=None):
    store = IdentityStore(tmp_path / "state.db", blob_threshold_bytes=blob_threshold_bytes)
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], node_id="n1")
    return store, run, node_run


def _append(store, run, node_run, **overrides):
    arguments = dict(
        run_id=run["id"],
        node_run_id=node_run["id"],
        node_id="n1",
        invocation_kind="agent_node",
        outcome_status="completed",
        usage_reported=True,
        usage_input_tokens=10,
        usage_output_tokens=5,
        reported_cost=1.0,
    )
    arguments.update(overrides)
    return store.append_invocation_usage(**arguments)


class TestMigrations:
    def test_old_schema_database_gains_columns_idempotently(self, tmp_path):
        db_path = tmp_path / "state.db"
        conn = sqlite3.connect(db_path)
        conn.executescript(
            """
            CREATE TABLE node_run_usage (
                id TEXT PRIMARY KEY, run_id TEXT, node_run_id TEXT, node_id TEXT,
                attempt_number INTEGER, invocation_kind TEXT, outcome_status TEXT,
                usage_reported INTEGER, reported_cost REAL, created_at TEXT
            );
            CREATE TABLE node_run_offered_context (
                id TEXT PRIMARY KEY, run_id TEXT, node_run_id TEXT, node_id TEXT,
                attempt_number INTEGER, source TEXT, prefix_tokens INTEGER,
                prefix_derivation TEXT, created_at TEXT
            );
            """
        )
        conn.close()

        IdentityStore(db_path)
        IdentityStore(db_path)

        assert _SCOPE_COLUMNS <= _columns(db_path, "node_run_usage")
        assert _PREFIX_COLUMNS <= _columns(db_path, "node_run_offered_context")
        assert {"usage_id", "transcript", "stderr", "command"} <= _columns(
            db_path, "node_run_transcripts"
        )


class TestUsageScope:
    def test_invalid_scope_is_rejected(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        with pytest.raises(ValueError):
            _append(store, run, node_run, reported_cost_scope="bogus")

    def test_scope_columns_round_trip(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        _append(
            store,
            run,
            node_run,
            session_id="s-2",
            resumed_session_id="s-1",
            session_input_tokens=30,
            session_cost=3.0,
            reported_cost_scope="session_cumulative",
        )
        row = store.list_invocation_usage(run["id"])[0]
        assert (row["session_id"], row["resumed_session_id"]) == ("s-2", "s-1")
        assert (row["session_input_tokens"], row["session_cost"]) == (30, 3.0)
        assert row["session_output_tokens"] is None
        assert row["reported_cost_scope"] == "session_cumulative"

    def test_latest_session_cumulative_returns_newest_and_falls_back_to_own(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        assert store.latest_session_cumulative("s-1") is None
        _append(store, run, node_run, session_id="s-1", usage_input_tokens=10, reported_cost=1.0)
        _append(
            store,
            run,
            node_run,
            session_id="s-1",
            usage_input_tokens=4,
            session_input_tokens=14,
            session_cost=2.5,
            reported_cost_scope="session_cumulative",
        )
        newest = store.latest_session_cumulative("s-1")
        assert newest["input_tokens"] == 14
        assert newest["cost"] == 2.5
        assert newest["output_tokens"] == 5

    def test_latest_session_cumulative_uses_own_figures_for_fresh_session(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        _append(store, run, node_run, session_id="s-9", usage_input_tokens=7, reported_cost=0.5)
        figures = store.latest_session_cumulative("s-9")
        assert (figures["input_tokens"], figures["cost"]) == (7, 0.5)

    def test_aggregates_exclude_session_cumulative_cost_but_keep_legacy_rows(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        _append(store, run, node_run, reported_cost=1.0)  # legacy: scope NULL
        _append(store, run, node_run, reported_cost=2.0, reported_cost_scope="own")
        _append(
            store,
            run,
            node_run,
            reported_cost=100.0,
            reported_cost_scope="session_cumulative",
            usage_input_tokens=1,
        )
        run_total = store.aggregate_run_usage(run["id"])
        node_total = store.aggregate_node_usage(node_run["id"])
        assert run_total["reported_cost"] == 3.0
        assert node_total["reported_cost"] == 3.0
        assert run_total["usage_input_tokens"] == 21

    def test_only_cumulative_cost_aggregates_to_none(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        _append(store, run, node_run, reported_cost=9.0, reported_cost_scope="session_cumulative")
        assert store.aggregate_run_usage(run["id"])["reported_cost"] is None


class TestOfferedContextComponents:
    def test_dict_derivation_round_trips_and_unknown_components_stay_null(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        usage_id = _append(store, run, node_run)
        offered = OfferedContext(
            prefix_tokens=100,
            prefix_derivation={"total": "measured:turn0", "node_prompt": "estimated:chars/4"},
            prefix_node_prompt_tokens=12,
            prefix_unattributed_tokens=88,
        )
        assert store.record_offered_context(usage_id, offered)
        row = store.list_offered_context(run["id"])[0]
        assert row["prefix_derivation"] == {
            "total": "measured:turn0",
            "node_prompt": "estimated:chars/4",
        }
        assert (row["prefix_node_prompt_tokens"], row["prefix_unattributed_tokens"]) == (12, 88)
        conn = sqlite3.connect(tmp_path / "state.db")
        nulls = conn.execute(
            "SELECT prefix_assistant_base_tokens IS NULL, prefix_mcp_tool_schema_tokens IS NULL, "
            "prefix_instruction_file_tokens IS NULL, prefix_listing_tokens IS NULL "
            "FROM node_run_offered_context"
        ).fetchone()
        conn.close()
        assert nulls == (1, 1, 1, 1)

    def test_legacy_string_derivation_decodes_as_total(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        usage_id = _append(store, run, node_run)
        store.record_offered_context(
            usage_id,
            OfferedContext(prefix_tokens=5, prefix_derivation="turn0.input+cache_write+cache_read"),
        )
        row = store.list_offered_context(run["id"])[0]
        assert row["prefix_derivation"] == {"total": "turn0.input+cache_write+cache_read"}

    def test_absent_derivation_stays_none(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        usage_id = _append(store, run, node_run)
        store.record_offered_context(usage_id, OfferedContext())
        assert store.list_offered_context(run["id"])[0]["prefix_derivation"] is None


class TestTranscripts:
    def test_small_transcript_is_stored_inline(self, tmp_path):
        store, run, node_run = _setup(tmp_path, blob_threshold_bytes=10_000)
        usage_id = _append(store, run, node_run)
        assert store.record_invocation_transcript(usage_id, ["claude", "-p"], "stream", "err")
        (item,) = store.list_invocation_transcripts(node_run["id"])
        assert item["command"] == ["claude", "-p"]
        assert (item["transcript"], item["stderr"]) == ("stream", "err")
        conn = sqlite3.connect(tmp_path / "state.db")
        refs = conn.execute("SELECT COUNT(*) FROM history_blob_refs").fetchone()[0]
        conn.close()
        assert refs == 0

    def test_large_transcript_is_stored_as_a_blob_and_resolved(self, tmp_path):
        store, run, node_run = _setup(tmp_path, blob_threshold_bytes=16)
        usage_id = _append(store, run, node_run)
        transcript = "x" * 200
        store.record_invocation_transcript(usage_id, ["claude"], transcript, "tiny")
        conn = sqlite3.connect(tmp_path / "state.db")
        fields = {row[0] for row in conn.execute("SELECT field FROM history_blob_refs")}
        stored = conn.execute("SELECT transcript FROM node_run_transcripts").fetchone()[0]
        conn.close()
        assert fields == {"transcript/1"}
        assert stored != transcript
        (item,) = store.list_invocation_transcripts(node_run["id"])
        assert item["transcript"] == transcript

    def test_unknown_usage_id_records_nothing(self, tmp_path):
        store, _run, node_run = _setup(tmp_path)
        assert store.record_invocation_transcript("missing", ["x"], "t", "e") is False
        assert store.list_invocation_transcripts(node_run["id"]) == []
