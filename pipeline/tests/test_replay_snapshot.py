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

"""REQ-PIPELINE-108 AC-006: every execution records a replay snapshot by reference.

The snapshot stores only what is not already recorded (rendered prompt, node-start
session transcript, uncommitted workspace diff); everything else is referenced from
its existing table at load time.
"""

import json
import sqlite3
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline import replay_snapshot
from artalized_pipeline.history_blobs import (
    DEFAULT_BLOB_THRESHOLD_BYTES,
    blob_digest_of,
    blob_path,
    blob_root_for,
)
from artalized_pipeline.replay_snapshot import (
    PART_ABSENT,
    PART_PRESENT,
    SNAPSHOT_VERSION,
    load_snapshot,
)
from tests._agent_run_harness import TOOL_NAME, run_agent_pipeline
from tests._helpers import register_cli_double
from tests.test_cache_lapse import _run_two_node_pipeline

_GIT_IDENTITY = ["-c", "user.name=t", "-c", "user.email=t@t"]

_RESULT_EVENT = {
    "type": "result",
    "subtype": "success",
    "is_error": False,
    "result": "done",
    "session_id": "sess-first",
    "model": "claude-haiku-5-5",
    "total_cost_usd": 0.001,
    "usage": {"input_tokens": 3, "output_tokens": 4},
}


def _double_script(session_id: str = "sess-first") -> str:
    """A CLI double that keeps a session JSONL and appends to it when resumed."""
    result = {**_RESULT_EVENT, "session_id": session_id}
    return f"""
import json
import os
import sys
from pathlib import Path

config_dir = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.cwd() / ".claude")
session_file = config_dir / "projects" / "proj" / "sess-first.jsonl"
if "--resume" in sys.argv:
    with session_file.open("a") as handle:
        handle.write('{{"line": "appended-after-node-start"}}\\n')
else:
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text('{{"line": "first"}}\\n')
print(json.dumps({result!r}))
"""


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *_GIT_IDENTITY, *args], cwd=root, capture_output=True, text=True, check=True
    ).stdout


def _init_repo(root: Path, ignore_everything: bool = False) -> str:
    """Create a repo with one commit and return that commit's id."""
    root.mkdir(parents=True, exist_ok=True)
    _git(root, "init", "-q")
    (root / "tracked.txt").write_text("base\n")
    (root / "staged.txt").write_text("base staged\n")
    ignore_lines = ["*", "!.gitignore"] if ignore_everything else []
    (root / ".gitignore").write_text("\n".join(ignore_lines) + "\n")
    _git(root, "add", "-A", "-f")
    _git(root, "commit", "-q", "-m", "init")
    return _git(root, "rev-parse", "HEAD").strip()


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double(TOOL_NAME):
        yield


def _node_run_ids(store, run_id: str) -> dict[str, str]:
    return {row["node_id"]: row["id"] for row in store.list_node_runs(run_id)}


def _load(store, db_path: Path, node_run_id: str):
    conn = sqlite3.connect(db_path)
    try:
        return load_snapshot(conn, blob_root_for(db_path), node_run_id)
    finally:
        conn.close()


def _snapshot_row(db_path: Path, node_run_id: str) -> dict:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT * FROM node_run_replay_snapshots WHERE node_run_id = ?", (node_run_id,)
        ).fetchone()
    finally:
        conn.close()
    return dict(row) if row else {}


_MIXED_NODES = {
    "prep": {"type": "script", "script": "printf ok", "input": {"topic": "weather"}},
    "report": {
        "type": "agent",
        "prompt": "Summarise.",
        "input": {"topic": "weather"},
    },
}


class TestAllParts:
    def test_all_parts_script_and_agent_nodes(self, tmp_path, monkeypatch) -> None:
        commit = _init_repo(tmp_path / "workspace", ignore_everything=True)
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _MIXED_NODES, _double_script())
        db_path = tmp_path / "workspace" / "state.db"
        node_run_ids = _node_run_ids(store, run_id)

        script = _load(store, db_path, node_run_ids["prep"])
        agent = _load(store, db_path, node_run_ids["report"])

        for snapshot in (script, agent):
            assert snapshot is not None
            assert snapshot.snapshot_version == SNAPSHOT_VERSION
            assert snapshot.parts["resolved_inputs"].state == PART_PRESENT
            assert snapshot.parts["resolved_inputs"].value == {"topic": "weather"}
            assert snapshot.parts["rendered_prompt"].state == PART_PRESENT
            assert snapshot.parts["execution_root_commit"].value == commit
            assert snapshot.parts["workspace_diff"].state == PART_ABSENT
        assert "printf ok" in script.parts["rendered_prompt"].value
        assert "Summarise." in agent.parts["rendered_prompt"].value
        assert agent.parts["offered_context"].state == PART_PRESENT
        assert agent.parts["served_model"].value == "claude-haiku-5-5"
        assert agent.parts["invocation_transcript"].state == PART_PRESENT
        assert agent.parts["session_transcript"].state == PART_ABSENT

    def test_execution_root_commit_matches_the_node_run_row(self, tmp_path, monkeypatch) -> None:
        _init_repo(tmp_path / "workspace", ignore_everything=True)
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _MIXED_NODES, _double_script())
        node_run = next(row for row in store.list_node_runs(run_id) if row["node_id"] == "report")

        snapshot = _load(store, tmp_path / "workspace" / "state.db", node_run["id"])

        assert snapshot.parts["execution_root_commit"].value == node_run["execution_root_commit"]
        assert snapshot.commit_copy_consistent is True

    def test_node_without_a_snapshot_loads_as_none(self, tmp_path, monkeypatch) -> None:
        store, _run_id = run_agent_pipeline(tmp_path, monkeypatch, _MIXED_NODES, _double_script())

        assert _load(store, tmp_path / "workspace" / "state.db", "no-such-node-run") is None


class TestByReference:
    def test_large_prompt_is_a_registered_blob_reference(self, tmp_path, monkeypatch) -> None:
        nodes = {
            "report": {
                "type": "agent",
                "prompt": "Summarise.",
                "additional_context": "x" * (DEFAULT_BLOB_THRESHOLD_BYTES + 4096),
            }
        }
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, nodes, _double_script())
        db_path = tmp_path / "workspace" / "state.db"
        node_run_id = _node_run_ids(store, run_id)["report"]

        row = _snapshot_row(db_path, node_run_id)
        digest = blob_digest_of(row["rendered_prompt"])
        conn = sqlite3.connect(db_path)
        refs = conn.execute(
            "SELECT field, digest FROM history_blob_refs WHERE node_run_id = ?", (node_run_id,)
        ).fetchall()
        conn.close()

        assert digest is not None
        assert ("snapshot/rendered_prompt", digest) in refs
        assert blob_path(blob_root_for(db_path), digest).is_file()
        loaded = _load(store, db_path, node_run_id)
        assert loaded.parts["rendered_prompt"].value.count("x") >= DEFAULT_BLOB_THRESHOLD_BYTES

    def test_recorded_data_is_referenced_not_duplicated(self, tmp_path, monkeypatch) -> None:
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _MIXED_NODES, _double_script())
        db_path = tmp_path / "workspace" / "state.db"
        node_run_id = _node_run_ids(store, run_id)["report"]

        row = _snapshot_row(db_path, node_run_id)
        stored_text = json.dumps(row)

        assert row
        assert "weather" not in stored_text
        assert "claude-haiku-5-5" not in stored_text
        assert "builtin_tools" not in stored_text

    def test_snapshot_table_has_only_the_planned_columns(self, tmp_path, monkeypatch) -> None:
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _MIXED_NODES, _double_script())
        db_path = tmp_path / "workspace" / "state.db"

        row = _snapshot_row(db_path, _node_run_ids(store, run_id)["report"])

        assert set(row) == {
            "node_run_id",
            "run_id",
            "node_id",
            "attempt_number",
            "snapshot_version",
            "rendered_prompt",
            "session_transcript",
            "workspace_diff",
            "execution_root_commit_ref",
            "pruned",
            "captured_at",
        }


class TestWorkspaceDiff:
    def _dirty_repo(self, root: Path) -> str:
        commit = _init_repo(root)
        (root / "staged.txt").write_text("staged change\n")
        _git(root, "add", "staged.txt")
        (root / "tracked.txt").write_text("unstaged change\n")
        (root / "untracked.txt").write_text("brand new\n")
        (root / "blob.bin").write_bytes(bytes(range(256)))
        return commit

    def test_dirty_workspace_diff_applies_cleanly_at_the_recorded_commit(self, tmp_path) -> None:
        source = tmp_path / "source"
        commit = self._dirty_repo(source)

        diff = replay_snapshot.capture_workspace_diff(source)

        clone = tmp_path / "clone"
        _git(tmp_path, "clone", "-q", str(source), str(clone))
        _git(clone, "checkout", "-q", commit)
        (clone / "patch.diff").write_text(diff)
        _git(clone, "apply", "--binary", "patch.diff")
        assert (clone / "staged.txt").read_text() == "staged change\n"
        assert (clone / "tracked.txt").read_text() == "unstaged change\n"
        assert (clone / "untracked.txt").read_text() == "brand new\n"
        assert (clone / "blob.bin").read_bytes() == bytes(range(256))

    def test_capture_leaves_the_real_index_unchanged(self, tmp_path) -> None:
        source = tmp_path / "source"
        self._dirty_repo(source)
        index_before = (source / ".git" / "index").read_bytes()
        status_before = _git(source, "status", "--porcelain")

        replay_snapshot.capture_workspace_diff(source)

        assert (source / ".git" / "index").read_bytes() == index_before
        assert _git(source, "status", "--porcelain") == status_before

    def test_engine_state_in_the_workspace_is_not_folded_into_the_diff(self, tmp_path) -> None:
        source = tmp_path / "source"
        self._dirty_repo(source)
        (source / "state.db").write_bytes(b"identity database")
        (source / "state.db-wal").write_bytes(b"wal")
        (source / "blobs").mkdir()
        (source / "blobs" / "abc").write_bytes(b"x" * 4096)
        (source / ".artalized").mkdir()
        (source / ".artalized" / "cache").write_text("cache\n")

        diff = replay_snapshot.capture_workspace_diff(source)

        assert "untracked.txt" in diff
        for engine_path in ("state.db", "blobs/abc", ".artalized"):
            assert engine_path not in diff

    def test_repeated_captures_do_not_grow_with_engine_state(self, tmp_path) -> None:
        source = tmp_path / "source"
        self._dirty_repo(source)
        (source / "blobs").mkdir()
        sizes = []
        for index in range(4):
            diff = replay_snapshot.capture_workspace_diff(source)
            (source / "blobs" / f"d{index}").write_text(diff)
            sizes.append(len(diff))

        assert len(set(sizes)) == 1

    def test_clean_tree_has_no_diff(self, tmp_path) -> None:
        source = tmp_path / "source"
        _init_repo(source)

        assert replay_snapshot.capture_workspace_diff(source) is None

    def test_outside_a_repository_has_no_diff(self, tmp_path) -> None:
        assert replay_snapshot.capture_workspace_diff(tmp_path) is None

    def test_diff_is_stored_on_the_snapshot_of_a_dirty_node_run(
        self, tmp_path, monkeypatch
    ) -> None:
        workspace = tmp_path / "workspace"
        _init_repo(workspace, ignore_everything=False)
        (workspace / "dirty.txt").write_text("uncommitted\n")
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _MIXED_NODES, _double_script())
        node_run_id = _node_run_ids(store, run_id)["prep"]

        loaded = _load(store, workspace / "state.db", node_run_id)

        assert loaded.parts["workspace_diff"].state == PART_PRESENT
        assert "+uncommitted" in loaded.parts["workspace_diff"].value


class TestSessionTranscript:
    def test_fork_node_captures_the_predecessor_transcript_as_it_stood(
        self, tmp_path, monkeypatch
    ) -> None:
        nodes = {
            "first": {"type": "agent", "prompt": "One.", "context": "fresh"},
            "second": {
                "type": "agent",
                "prompt": "Two.",
                "context": "fork",
                "input": {"upstream_output": "${nodes.first.output}"},
            },
        }
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, nodes, _double_script())
        db_path = tmp_path / "workspace" / "state.db"
        node_run_ids = _node_run_ids(store, run_id)

        first = _load(store, db_path, node_run_ids["first"])
        second = _load(store, db_path, node_run_ids["second"])

        assert first.parts["session_transcript"].state == PART_ABSENT
        assert second.parts["session_transcript"].state == PART_PRESENT
        assert second.parts["session_transcript"].value == '{"line": "first"}\n'

    def test_locator_finds_a_session_file_under_any_project_directory(self, tmp_path) -> None:
        session_file = tmp_path / "projects" / "some-project" / "abc.jsonl"
        session_file.parent.mkdir(parents=True)
        session_file.write_text("one\n")

        assert replay_snapshot.capture_session_transcript(tmp_path, "abc") == "one\n"
        assert replay_snapshot.capture_session_transcript(tmp_path, "missing") is None


class TestRetentionStates:
    def test_pruned_row_reports_every_snapshot_part_pruned(self, tmp_path, monkeypatch) -> None:
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _MIXED_NODES, _double_script())
        db_path = tmp_path / "workspace" / "state.db"
        node_run_id = _node_run_ids(store, run_id)["report"]
        conn = sqlite3.connect(db_path)
        conn.execute(
            "UPDATE node_run_replay_snapshots SET pruned = 1, rendered_prompt = NULL "
            "WHERE node_run_id = ?",
            (node_run_id,),
        )
        conn.commit()
        conn.close()

        snapshot = _load(store, db_path, node_run_id)

        assert snapshot.pruned is True
        assert snapshot.parts["rendered_prompt"].state == replay_snapshot.PART_PRUNED

    def test_blob_whose_file_is_gone_reports_pruned(self, tmp_path, monkeypatch) -> None:
        nodes = {
            "report": {
                "type": "agent",
                "prompt": "Summarise.",
                "additional_context": "y" * (DEFAULT_BLOB_THRESHOLD_BYTES + 4096),
            }
        }
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, nodes, _double_script())
        db_path = tmp_path / "workspace" / "state.db"
        node_run_id = _node_run_ids(store, run_id)["report"]
        digest = blob_digest_of(_snapshot_row(db_path, node_run_id)["rendered_prompt"])
        blob_path(blob_root_for(db_path), digest).unlink()

        snapshot = _load(store, db_path, node_run_id)

        assert snapshot.parts["rendered_prompt"].state == replay_snapshot.PART_PRUNED


class TestMockAgent:
    def test_mock_agent_node_records_its_prompt_and_input(self, tmp_path, monkeypatch) -> None:
        rows, _ = _run_two_node_pipeline(
            tmp_path, monkeypatch, "fresh", clock_offset=None, ai_tool="artalized-mock-agent"
        )
        db_path = tmp_path / "workspace" / "state.db"

        snapshot = _load(None, db_path, rows["second"]["node_run_id"])

        assert snapshot is not None
        assert snapshot.parts["rendered_prompt"].state == PART_PRESENT
        assert "Continue." in snapshot.parts["rendered_prompt"].value
