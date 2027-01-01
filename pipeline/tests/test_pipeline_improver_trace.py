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

"""Tests for the improver run trace (REQ-PLATFORM-061 task 01)."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(
    0, str(_REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts")
)

import improver_measure  # noqa: E402
import improver_trace  # noqa: E402

from artalized_pipeline.exercise_run import _ensure_hitl_schema  # noqa: E402
from artalized_pipeline.identity import IdentityStore  # noqa: E402


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True)


def _make_snapshot(tmp_path: Path) -> Path:
    bare = tmp_path / "origin.git"
    bare.mkdir()
    _git(tmp_path, "init", "--bare", "-b", "main", str(bare))
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init")
    _git(seed, "config", "user.email", "t@example.com")
    _git(seed, "config", "user.name", "T")
    (seed / "README.md").write_text("hello\n", encoding="utf-8")
    _git(seed, "add", "README.md")
    _git(seed, "commit", "-m", "seed")
    _git(seed, "remote", "add", "origin", str(bare))
    _git(seed, "push", "origin", "HEAD:refs/heads/main")
    clone = tmp_path / "snapshot"
    subprocess.run(
        ["git", "clone", str(bare), str(clone)], check=True, capture_output=True, text=True
    )
    return clone


def _insert_node_run(conn, run_id, node_id, status, output=None, attempt=1):
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, output, attempt) "
        "VALUES (?, ?, ?, ?, ?, '2026-01-01T00:00:00Z', ?, ?)",
        (f"{run_id}-{node_id}", run_id, node_id, node_id, status, output, attempt),
    )


def test_trace_captures_every_key(tmp_path: Path) -> None:
    snapshot = _make_snapshot(tmp_path)
    copy = tmp_path / "copy"
    subprocess.run(
        ["git", "clone", str(snapshot), str(copy)], check=True, capture_output=True, text=True
    )
    bare = subprocess.run(
        ["git", "-C", str(snapshot), "config", "remote.origin.url"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    fresh_origin = tmp_path / "fresh-origin.git"
    shutil.copytree(bare, fresh_origin)
    _git(copy, "remote", "set-url", "origin", str(fresh_origin))
    _git(copy, "config", "user.email", "t@example.com")
    _git(copy, "config", "user.name", "T")
    (copy / "out.txt").write_text("data\n", encoding="utf-8")
    _git(copy, "add", "out.txt")
    _git(copy, "commit", "-m", "add out")
    _git(copy, "checkout", "-b", "feature")
    _git(copy, "push", "origin", "feature")
    (copy / "untracked.md").write_text("x\n", encoding="utf-8")
    (copy / ".artalized").mkdir()
    (copy / ".artalized" / "ignored.txt").write_text("skip\n", encoding="utf-8")

    db_path = copy / ".artalized" / "state.db"
    IdentityStore(db_path)
    _ensure_hitl_schema(db_path)
    conn = sqlite3.connect(str(db_path))
    _insert_node_run(
        conn,
        "r1",
        "producer",
        "completed",
        json.dumps({"summary": "ok", "undeclared": 1, "pr": "https://github.com/o/r/pull/7"}),
    )
    _insert_node_run(conn, "r1", "gated", "skipped")
    _insert_node_run(conn, "r1", "retrying", "completed", attempt=3)
    conn.execute(
        "INSERT INTO hitl_items (id, pipeline_id, content, status, response, created_at, updated_at, run_id, node_label) "
        "VALUES ('h1', 'p', ?, 'resolved', 'yes', '2026-01-01', '2026-01-01', 'r1', 'ask')",
        ("q" * 500,),
    )
    conn.commit()
    conn.close()

    doc = {
        "pipeline": {
            "nodes": {
                "producer": {"outputs": {"summary": {"type": "string"}, "pr": {"type": "string"}}},
                "gated": {"when": "x"},
                "retrying": {"retry": {"max": 3}},
                "never": {},
            }
        }
    }
    trace = improver_trace.capture_trace(db_path, "r1", copy, snapshot, doc)

    assert set(trace) == {
        "files_written",
        "git_operations",
        "declared_outputs",
        "human_interactions",
        "decision_points",
        "node_statuses",
    }
    paths = {entry["path"]: entry["sha256"] for entry in trace["files_written"]}
    assert paths == {
        "out.txt": hashlib.sha256(b"data\n").hexdigest(),
        "untracked.md": hashlib.sha256(b"x\n").hexdigest(),
    }
    git_ops = trace["git_operations"]
    assert [c["subject"] for c in git_ops["commits"]] == ["add out"]
    assert "refs/heads/feature" in git_ops["local_refs"]
    assert "refs/heads/feature" in git_ops["remote_pushes"]
    assert git_ops["pull_requests"] == [
        {"kind": "pull_request", "url": "https://github.com/o/r/pull/7"}
    ]
    assert trace["declared_outputs"]["producer"] == {
        "summary": "ok",
        "pr": "https://github.com/o/r/pull/7",
    }
    assert len(trace["human_interactions"][0]["content"]) == 200
    assert trace["human_interactions"][0]["response"] == "yes"
    points = {p["node"]: p for p in trace["decision_points"]}
    assert points["gated"]["ran"] is False
    assert points["retrying"]["attempts"] == 3
    assert points["never"]["kind"] == "not_run"
    assert trace["node_statuses"]["producer"] == "completed"


def test_cached_measurement_without_trace_still_loads() -> None:
    cached = {
        "passed": True,
        "failed_checks": [],
        "status": "completed",
        "run_id": "r",
        "metrics": {},
        "simulated_user_usage": None,
        "served_models": [],
    }
    measurement = improver_measure.RunMeasurement(**cached)

    assert measurement.trace is None
    assert measurement.to_dict()["trace"] is None


def test_the_outputs_of_an_agent_message_are_read_from_its_last_json_block() -> None:
    message = 'Two entries.\n\n```json\n{"a": 1}\n```\nFinal:\n\n```json\n{"bullets": "- one"}\n```'

    assert improver_trace._output_document(message) == {"bullets": "- one"}
    assert improver_trace._output_document('{"bullets": ""}') == {"bullets": ""}
    assert improver_trace._output_document("no outputs here") is None
