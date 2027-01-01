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

"""Tests for the per-variant usage analysis (REQ-PLATFORM-062, TC-002/TC-003)."""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2] / "packs/artalized/nodes/pipeline-improver/scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_usage  # noqa: E402

from artalized_pipeline.identity import IdentityStore, RunStatus  # noqa: E402

PIPELINE_DOC = {"pipeline": {"nodes": {"a": {"type": "agent"}, "b": {"type": "agent"}}}}
OFFERED = ["Bash", "Read", "Edit", "Grep"]


def _seed_run(tmp_path, name, called_turn_tools, chunks, offered_for_a=True):
    store = IdentityStore(tmp_path / f"{name}.db")
    branch = store.create_branch("pipe", "main")
    run = store.create_run("pipe", branch["id"], "api", dag_snapshot_id="snap")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_a = store.create_node_run(run["id"], node_id="a")
    store.create_node_run(run["id"], node_id="b")
    conn = sqlite3.connect(str(store._db_path))
    if offered_for_a:
        conn.execute(
            "INSERT INTO node_run_offered_context (id, run_id, node_run_id, node_id, attempt_number, source, "
            "builtin_tools, mcp_servers, instruction_files, prefix_tokens, created_at) "
            "VALUES (?, ?, ?, 'a', 1, 'claude_code_init', ?, ?, ?, 100, 't')",
            (
                f"oc-{name}",
                run["id"],
                node_a["id"],
                json.dumps(OFFERED),
                json.dumps([{"name": "x", "status": "connected", "tools": ["a"]}]),
                json.dumps(["CLAUDE.md"]),
            ),
        )
    for index, tool in enumerate(called_turn_tools):
        conn.execute(
            "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, turn_index, "
            "turn_kind, tool_name, created_at) VALUES (?, ?, ?, 'a', 1, ?, 'tool_round_trip', ?, 't')",
            (f"t-{name}-{index}", run["id"], node_a["id"], index, tool),
        )
    for index, content in enumerate(chunks):
        conn.execute(
            "INSERT INTO node_run_output_chunks (id, node_run_id, run_id, seq, stream, content, created_at) "
            "VALUES (?, ?, ?, ?, 'stdout', ?, 't')",
            (f"c-{name}-{index}", node_a["id"], run["id"], index, content),
        )
    conn.commit()
    conn.close()
    return store._db_path, run["id"]


def test_remove_list_spans_runs_and_unknown_stays_null(tmp_path):
    db1, run1 = _seed_run(tmp_path, "r1", ["Bash"], ['[tool] Read {"file_path": "x.py"}'])
    db2, run2 = _seed_run(tmp_path, "r2", ["Edit"], ["[tool] Edit {}"])
    usage = variant_of([(db1, run1), (db2, run2)])
    assert usage["a"]["remove_list"] == ["Grep", "mcp__x__a"]
    assert usage["b"]["remove_list"] is None
    assert usage["a"]["offered_totals"]["builtin_tools"] == 4
    assert usage["a"]["offered_totals"]["prefix_tokens_median"] == 100


def test_administration_list_matches_classifier(tmp_path):
    chunks = [
        '[tool] Bash {"command": "git worktree add x"}',
        '[tool] Bash {"command": "pytest -q"}',
    ]
    db, run = _seed_run(tmp_path, "r1", [], chunks)
    usage = variant_of([(db, run)])
    admin = usage["a"]["administration"]
    assert admin["counts"] == {"worktree_branch": 1}
    assert admin["evidence"]["worktree_branch"][0]["evidence"]["tool"] == "Bash"
    assert "Bash" in improver_usage.capture_usage(db, run, PIPELINE_DOC)["a"]["called_tools"]


def test_missing_tables_return_empty(tmp_path):
    db = tmp_path / "old.db"
    sqlite3.connect(str(db)).close()
    assert improver_usage.capture_usage(db, "run", PIPELINE_DOC) == {}
    assert improver_usage.capture_usage(db, None, PIPELINE_DOC) == {}


def variant_of(runs):
    return improver_usage.variant_usage(
        [improver_usage.capture_usage(db, run, PIPELINE_DOC) for db, run in runs]
    )


def test_tool_call_counts_count_turns_with_a_tool_and_omit_unknown_nodes(tmp_path):
    db, run = _seed_run(tmp_path, "r1", ["Bash", "Bash", "Read"], [])
    assert improver_usage.tool_call_counts(db, run) == {"a": 3}
    assert improver_usage.tool_call_counts(db, None) == {}
    assert improver_usage.tool_call_counts(tmp_path / "missing.db", run) == {}


def test_a_node_whose_turns_called_no_tool_counts_zero(tmp_path):
    db, run = _seed_run(tmp_path, "r1", [None], [])

    assert improver_usage.tool_call_counts(db, run) == {"a": 0}


def test_tool_call_counts_exclude_sub_agent_turns(tmp_path):
    db, run = _seed_run(tmp_path, "r2", ["Bash", "Read"], [])
    conn = sqlite3.connect(str(db))
    node_run_id = conn.execute("SELECT node_run_id FROM node_run_turns LIMIT 1").fetchone()[0]
    conn.execute(
        "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, turn_index, "
        "turn_kind, tool_name, sub_agent_tool_use_id, sub_agent_type, sub_agent_parent_turn_index, created_at) "
        "VALUES ('t-sub', ?, ?, 'a', 1, 0, 'tool_round_trip', 'Grep', 'toolu_1', 'general-purpose', 1, 't')",
        (run, node_run_id),
    )
    conn.commit()
    conn.close()
    assert improver_usage.tool_call_counts(db, run) == {"a": 2}
    assert improver_usage.capture_usage(db, run, PIPELINE_DOC)["a"]["called_tools"] == [
        "Bash",
        "Read",
    ]


def test_tool_call_counts_read_a_ledger_without_the_sub_agent_marker(tmp_path):
    db, run = _seed_run(tmp_path, "r3", ["Bash", "Read"], [])
    conn = sqlite3.connect(str(db))
    conn.executescript(
        "ALTER TABLE node_run_turns RENAME TO node_run_turns_new;"
        "CREATE TABLE node_run_turns (id TEXT, run_id TEXT, node_run_id TEXT, node_id TEXT, "
        "attempt_number INTEGER, turn_index INTEGER, turn_kind TEXT, tool_name TEXT, created_at TEXT);"
        "INSERT INTO node_run_turns SELECT id, run_id, node_run_id, node_id, attempt_number, turn_index, "
        "turn_kind, tool_name, created_at FROM node_run_turns_new;"
    )
    conn.commit()
    conn.close()
    assert improver_usage.tool_call_counts(db, run) == {"a": 2}


def _add_turn(db, run, node_id, turn_index, tool_name, sub_agent_tool_use_id=None):
    conn = sqlite3.connect(str(db))
    node_run_id = conn.execute(
        "SELECT id FROM node_runs WHERE run_id = ? AND node_id = ?", (run, node_id)
    ).fetchone()[0]
    columns = "id, run_id, node_run_id, node_id, attempt_number, turn_index, turn_kind, tool_name, created_at"
    values = [
        f"x-{node_id}-{turn_index}",
        run,
        node_run_id,
        node_id,
        1,
        turn_index,
        "human_prompt" if tool_name is None else "tool_round_trip",
        tool_name,
        "t",
    ]
    if sub_agent_tool_use_id:
        columns += ", sub_agent_tool_use_id, sub_agent_type, sub_agent_parent_turn_index"
        values += [sub_agent_tool_use_id, "general-purpose", 1]
    conn.execute(
        f"INSERT INTO node_run_turns ({columns}) VALUES ({', '.join('?' * len(values))})", values
    )
    conn.commit()
    conn.close()


def test_turn_counts_count_every_main_agent_turn_and_omit_unknown_nodes(tmp_path):
    db, run = _seed_run(tmp_path, "t1", ["Bash", "Read"], [])
    _add_turn(db, run, "a", 10, None)
    _add_turn(db, run, "a", 11, "Grep", sub_agent_tool_use_id="toolu_1")

    assert improver_usage.turn_counts(db, run) == {"a": 3}
    assert improver_usage.tool_call_counts(db, run) == {"a": 2}
    assert "b" not in improver_usage.turn_counts(db, run)


def test_turn_counts_are_empty_without_a_run_or_ledger(tmp_path):
    db, run = _seed_run(tmp_path, "t2", ["Bash"], [])

    assert improver_usage.turn_counts(db, None) == {}
    assert improver_usage.turn_counts(tmp_path / "missing.db", run) == {}
