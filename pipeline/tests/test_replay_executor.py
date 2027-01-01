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

"""REQ-PIPELINE-108: the replay worker re-runs one recorded node, original or patched.

The runs execute real nodes against a scripted CLI double (agent nodes) or real
shell scripts; nothing here calls a live model. The workspace is a git
checkout, as a replay environment is a scratch clone of one.
"""

import hashlib
import json
import os
import re
import sqlite3
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline import cli
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.history_blobs import blob_root_for, store_if_large
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.replay_environment import RecordedToolResult, recorded_gh_responses
from artalized_pipeline.replay_executor import (
    ReplayPatch,
    ReplayWorkerError,
    compute_replay_definition_hashes,
    parse_patch,
    run_replay,
    write_patch_files,
)
from artalized_pipeline.replay_preflight import ReplayRefused
from artalized_pipeline.replay_store import (
    create_comparison,
    ensure_replay_tables,
    get_comparison,
)
from artalized_pipeline.run_launcher import build_replay_worker_command
from tests._agent_run_harness import TOOL_NAME, run_agent_pipeline
from tests._helpers import register_cli_double, write_model_mapping
from tests.e2e.harness import ScriptedHitlResolver

_GIT_IDENTITY = ["-c", "user.name=t", "-c", "user.email=t@t"]
_PIPELINE_ID = "agent-run-test"
_PROJECT_ID = "project-1"

_RESULT_EVENT = {
    "type": "result",
    "subtype": "success",
    "is_error": False,
    "result": "drafted",
    "session_id": "sess-first",
    "model": "claude-old-model",
    "total_cost_usd": 0.002,
    "usage": {"input_tokens": 3, "output_tokens": 4},
}
_DOUBLE = f"import json\nprint(json.dumps({_RESULT_EVENT!r}))\n"

_HITL_DDL = (
    "CREATE TABLE IF NOT EXISTS hitl_items "
    "(id TEXT, pipeline_id TEXT, content TEXT, status TEXT, response TEXT,"
    " created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT,"
    " node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
)


def _asking_script(asks: int) -> str:
    """An interactive script that asks *asks* questions through the dialog channel."""
    return (
        f"for i in $(seq 1 {asks}); do "
        'printf \'{"prompt": "Continue?", "type": "text"}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
        'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done; '
        'rm -f "$ARTALIZED_DIALOG_DIR/response.json"; done; printf finished'
    )


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double(TOOL_NAME):
        yield


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *_GIT_IDENTITY, *args], cwd=root, capture_output=True, text=True, check=True
    ).stdout


class _Recorded:
    """A recorded pipeline run in a git workspace, and the handles a replay test needs."""

    def __init__(
        self,
        tmp_path: Path,
        monkeypatch,
        nodes: dict,
        hitl_answers: list[str] | None = None,
    ) -> None:
        self.tmp_path = tmp_path
        self.workspace = tmp_path / "workspace"
        self.workspace.mkdir()
        _git(self.workspace, "init", "-q")
        (self.workspace / ".gitignore").write_text("state.db*\nblobs/\n.temp/\nbin/\n.artalized/\n")
        (self.workspace / "tracked.txt").write_text("base\n")
        _git(self.workspace, "add", "-A")
        _git(self.workspace, "commit", "-q", "-m", "base")
        self.db_path = self.workspace / "state.db"
        sqlite3.connect(self.db_path).execute(_HITL_DDL).connection.commit()
        write_model_mapping(self.workspace, {"haiku": "claude-old-model"})
        resolver = ScriptedHitlResolver(self.db_path, hitl_answers or [])
        resolver.start()
        try:
            self.store, self.run_id = run_agent_pipeline(tmp_path, monkeypatch, nodes, _DOUBLE)
        finally:
            resolver.stop()
        self.pipeline_path = self.workspace / f"{_PIPELINE_ID}.yaml"
        self.config = validate_pipeline_startup(self.workspace, self.pipeline_path)
        self.node_run_ids = {
            row["node_id"]: row["id"] for row in self.store.list_node_runs(self.run_id)
        }
        self.scratch_root = tmp_path / "scratch"
        self.blob_root = blob_root_for(self.db_path)

    def node(self, node_id: str):
        return next(node for node in self.config.nodes if node.id == node_id)

    def rewrite_pipeline(self, nodes: dict) -> None:
        import yaml

        document = yaml.safe_load(self.pipeline_path.read_text())
        document["pipeline"]["nodes"] = nodes
        self.pipeline_path.write_text(yaml.dump(document))

    def connection(self) -> sqlite3.Connection:
        return sqlite3.connect(self.db_path)

    def source_dump(self) -> str:
        """The source run's rows as sorted SQL text, for a byte-for-byte comparison."""
        conn = self.connection()
        try:
            lines: list[str] = []
            for table, key in (
                ("node_runs", "run_id"),
                ("run_variables", "run_id"),
                ("node_run_usage", "run_id"),
                ("node_run_transcripts", None),
                ("node_run_replay_snapshots", "run_id"),
            ):
                if key is None:
                    rows = conn.execute(
                        f"SELECT * FROM {table} WHERE node_run_id IN "
                        "(SELECT id FROM node_runs WHERE run_id = ?)",
                        (self.run_id,),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        f"SELECT * FROM {table} WHERE {key} = ?", (self.run_id,)
                    ).fetchall()
                lines.extend(f"{table}|{row!r}" for row in sorted(rows, key=repr))
            return "\n".join(lines)
        finally:
            conn.close()

    def new_replay(self, node_id: str, samples: int = 2, patch: dict | None = None) -> dict:
        """Create the replay run and its comparison row, as the server does before launch."""
        branch = self.store.get_or_create_branch(_PIPELINE_ID, "replay")
        run = self.store.create_run(
            pipeline_id=_PIPELINE_ID,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id=f"{_PIPELINE_ID}-replay",
        )
        self.store.transition_run(run["id"], RunStatus.RUNNING)
        patch_ref = None
        conn = self.connection()
        try:
            conn.execute(
                "UPDATE runs SET replay_of_node_run_id = ? WHERE id = ?",
                (self.node_run_ids[node_id], run["id"]),
            )
            if patch is not None:
                patch_ref = store_if_large(self.blob_root, json.dumps(patch), 0)
            ensure_replay_tables(conn)
            comparison_id = create_comparison(
                conn,
                project_id=_PROJECT_ID,
                replay_run_id=run["id"],
                source_node_run_id=self.node_run_ids[node_id],
                node_identity=f"workspace:{_PIPELINE_ID}/{node_id}",
                definition_hash_a="a",
                definition_hash_b="b",
                patch_blob=patch_ref,
                dispatch_class="sampled",
                samples_per_side=samples,
            )
            conn.commit()
        finally:
            conn.close()
        return {"run_id": run["id"], "comparison_id": comparison_id, "patch_ref": patch_ref}

    def replay(self, node_id: str, samples: int = 2, patch: dict | None = None, **keywords):
        replay = self.new_replay(node_id, samples, patch)
        replay["result"] = run_replay(
            self.db_path,
            replay["run_id"],
            self.node_run_ids[node_id],
            samples,
            replay["patch_ref"],
            workspace_root=self.workspace,
            pipeline_path=self.pipeline_path,
            scratch_root=self.scratch_root,
            **keywords,
        )
        return replay

    def comparison(self, replay: dict) -> dict:
        conn = self.connection()
        try:
            return get_comparison(conn, replay["comparison_id"], self.blob_root)
        finally:
            conn.close()

    def replay_node_runs(self, replay: dict) -> list[dict]:
        return self.store.list_node_runs(replay["run_id"])


def _agent_nodes() -> dict:
    return {
        "draft": {
            "type": "agent",
            "prompt": "Draft it.",
            "model": "haiku",
            "side_effects": "none",
        },
        "tally": {
            "type": "script",
            "script": "printf tallied",
            "side_effects": "none",
            "input": {"text": "${nodes.draft.output}"},
        },
    }


def _tree_digest(root: Path) -> dict[str, tuple[str, int]]:
    return {
        path.relative_to(root).as_posix(): (
            hashlib.sha256(path.read_bytes()).hexdigest(),
            path.stat().st_mtime_ns,
        )
        for path in sorted(root.rglob("*"))
        if path.is_file() and ".artalized/runs" not in path.as_posix()
    }


class TestSamplesAndDistribution:
    def test_agent_node_runs_n_samples_per_side_with_a_distribution(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())

        replay = recorded.replay("draft", samples=3)

        comparison = recorded.comparison(replay)
        assert comparison["status"] == "completed"
        per_side = {
            side: [s for s in comparison["samples"] if s["side"] == side] for side in ("a", "b")
        }
        assert [len(per_side["a"]), len(per_side["b"])] == [3, 3]
        assert {s["outcome"] for s in comparison["samples"]} == {"completed"}
        assert {s["output"] for s in comparison["samples"]} == {"drafted"}
        for side in ("a", "b"):
            block = comparison["distribution"][side]
            assert block["sample_count"] == 3
            assert block["outcomes"] == {"completed": 3}
            assert set(block["total_tokens"]) == {"min", "median", "p95", "max"}
            assert set(block["duration_seconds"]) == {"min", "median", "p95", "max"}
            assert block["total_tokens"]["median"] == 7
        assert comparison["output_diff"] is None

    def test_script_node_runs_once_per_side_and_stores_a_unified_diff(
        self, tmp_path, monkeypatch
    ) -> None:
        nodes = {"stamp": {"type": "script", "script": "date +%s%N", "side_effects": "none"}}
        recorded = _Recorded(tmp_path, monkeypatch, nodes)

        replay = recorded.replay("stamp", samples=5)

        comparison = recorded.comparison(replay)
        assert len(comparison["samples"]) == 2
        assert sorted(s["side"] for s in comparison["samples"]) == ["a", "b"]
        assert comparison["distribution"] is None
        assert "--- side_a" in comparison["output_diff"]
        assert "+++ side_b" in comparison["output_diff"]

    def test_each_sample_cost_is_attributed_to_a_node_run_under_the_replay_run(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())

        replay = recorded.replay("draft", samples=2)

        node_runs = recorded.replay_node_runs(replay)
        comparison = recorded.comparison(replay)
        assert len(node_runs) == 4
        sample_run_ids = {s["node_run_id"] for s in comparison["samples"]}
        assert sample_run_ids == {row["id"] for row in node_runs}
        for row in node_runs:
            usage = recorded.store.aggregate_node_usage(row["id"])
            assert usage["usage_input_tokens"] == 3
            assert usage["usage_output_tokens"] == 4
            assert usage["reported_cost"] == pytest.approx(0.002)
        assert {s["total_tokens"] for s in comparison["samples"]} == {7}
        assert [s["reported_cost"] for s in comparison["samples"]] == [pytest.approx(0.002)] * 4


class TestSingleShotInputs:
    def test_a_replayed_single_shot_agent_node_carries_its_inputs_in_the_prompt(
        self, tmp_path, monkeypatch
    ) -> None:
        from artalized_pipeline import runner

        nodes = {
            "shot": {
                "type": "agent",
                "prompt": "Echo it.",
                "model": "haiku",
                "side_effects": "none",
                "single_shot": True,
                "input": {"text": "hello"},
            },
        }
        recorded = _Recorded(tmp_path, monkeypatch, nodes)
        seen: list[dict | None] = []
        real_execute_node = runner.execute_node

        def spy(*args, **kwargs):
            seen.append(kwargs.get("interpolated_inputs"))
            return real_execute_node(*args, **kwargs)

        monkeypatch.setattr(runner, "execute_node", spy)

        recorded.replay("shot", samples=1)

        assert seen
        assert all(inputs == {"text": "hello"} for inputs in seen)


class TestIsolation:
    def test_only_the_selected_node_executes(self, tmp_path, monkeypatch) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())

        replay = recorded.replay("draft", samples=2)

        node_runs = recorded.replay_node_runs(replay)
        assert {row["node_id"] for row in node_runs} == {"draft"}
        assert len(node_runs) == 4

    def test_the_source_run_rows_are_byte_identical_after_a_replay(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())
        before = recorded.source_dump()
        assert "draft" in before

        recorded.replay("draft", samples=2, patch={"prompt": "Draft it differently."})

        assert recorded.source_dump() == before

    def test_the_installed_pack_and_checkout_are_not_written(self, tmp_path, monkeypatch) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())
        before = _tree_digest(recorded.workspace / ".artalized")
        checkout_before = _git(recorded.workspace, "status", "--porcelain")

        recorded.replay("draft", samples=2, patch={"prompt": "Draft it differently."})

        assert _tree_digest(recorded.workspace / ".artalized") == before
        assert _git(recorded.workspace, "status", "--porcelain") == checkout_before

    def test_workspace_worktree_is_removed_after_the_replay(self, tmp_path, monkeypatch) -> None:
        nodes = {"stamp": {"type": "script", "script": "printf done", "side_effects": "workspace"}}
        recorded = _Recorded(tmp_path, monkeypatch, nodes)

        replay = recorded.replay("stamp")

        assert recorded.comparison(replay)["status"] == "completed"
        worktrees = [
            line for line in _git(recorded.workspace, "worktree", "list").splitlines() if line
        ]
        assert len(worktrees) == 1
        assert list(recorded.scratch_root.glob("replay-*")) == []


class TestPatchedDefinition:
    def test_a_patched_prompt_changes_the_side_b_definition_hash(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())
        patch = {"prompt": "Draft it, but shorter."}
        scratch = tmp_path / "hash-scratch"
        scratch.mkdir()
        hash_a, hash_b = compute_replay_definition_hashes(
            recorded.workspace,
            recorded.pipeline_path,
            recorded.config,
            recorded.node("draft"),
            parse_patch(json.dumps(patch)),
            scratch,
        )
        assert hash_a != hash_b

        replay = recorded.replay("draft", samples=1, patch=patch, expected_definition_hash_b=hash_b)

        by_side = {
            sample["side"]: recorded.store.get_node_run(sample["node_run_id"])
            for sample in recorded.comparison(replay)["samples"]
        }
        assert by_side["a"]["definition_hash"] == hash_a
        assert by_side["b"]["definition_hash"] == hash_b
        source_hash = recorded.store.get_node_run(recorded.node_run_ids["draft"])["definition_hash"]
        assert source_hash == hash_a

    def test_without_a_patch_both_sides_share_the_original_hash(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())
        scratch = tmp_path / "hash-scratch"
        scratch.mkdir()

        hash_a, hash_b = compute_replay_definition_hashes(
            recorded.workspace,
            recorded.pipeline_path,
            recorded.config,
            recorded.node("draft"),
            None,
            scratch,
        )

        assert hash_a == hash_b

    def test_a_worker_hash_that_disagrees_with_the_servers_fails_the_comparison(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())

        with pytest.raises(ReplayWorkerError, match="definition hash mismatch"):
            recorded.replay(
                "draft", samples=1, patch={"prompt": "x"}, expected_definition_hash_b="0" * 64
            )

        comparison = recorded.comparison({"comparison_id": _only_comparison_id(recorded)})
        assert comparison["status"] == "failed"
        assert "definition hash mismatch" in comparison["refusal_reason"]

    def test_a_patch_naming_a_file_the_node_may_not_replace_is_refused(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())

        with pytest.raises(ReplayRefused) as refused:
            recorded.replay("draft", samples=1, patch={"assets": {"scripts/evil.sh": "rm -rf /"}})

        assert refused.value.reason_code == "patch_not_applicable"
        comparison = recorded.comparison({"comparison_id": _only_comparison_id(recorded)})
        assert comparison["status"] == "refused"
        assert recorded.replay_node_runs({"run_id": _only_run_id(recorded)}) == []

    def test_a_prompt_patch_on_a_node_without_an_inline_prompt_is_refused(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())

        with pytest.raises(ReplayRefused) as refused:
            recorded.replay("tally", patch={"prompt": "x"})

        assert refused.value.reason_code == "patch_not_applicable"

    @pytest.mark.parametrize(
        "text", ["not json", "[]", "{}", '{"prompt": 3}', '{"assets": {"a": 1}}', '{"other": 1}']
    )
    def test_a_malformed_patch_is_refused(self, text) -> None:
        with pytest.raises(ReplayRefused) as refused:
            parse_patch(text)
        assert refused.value.reason_code == "patch_not_applicable"

    def test_a_valid_patch_parses(self) -> None:
        assert parse_patch('{"prompt": "p", "assets": {"context.md": "c"}}') == ReplayPatch(
            prompt="p", assets={"context.md": "c"}
        )


class TestPatchedAssetFiles:
    def test_a_patched_script_with_a_shebang_keeps_the_ability_to_run(self, tmp_path) -> None:
        patch = parse_patch(
            json.dumps(
                {
                    "assets": {
                        "scripts/tally.py": "#!/usr/bin/env python3\nprint('tally')\n",
                        "context.md": "# context\n",
                    }
                }
            )
        )

        written = write_patch_files(patch, tmp_path / "patched")

        assert os.access(written["scripts/tally.py"], os.X_OK)
        assert not os.access(written["context.md"], os.X_OK)


def _only_comparison_id(recorded: _Recorded) -> str:
    conn = recorded.connection()
    try:
        return conn.execute("SELECT id FROM node_replay_comparisons").fetchone()[0]
    finally:
        conn.close()


def _only_run_id(recorded: _Recorded) -> str:
    conn = recorded.connection()
    try:
        return conn.execute("SELECT replay_run_id FROM node_replay_comparisons").fetchone()[0]
    finally:
        conn.close()


class TestRefusals:
    def test_a_preflight_refusal_stamps_the_comparison_refused_and_runs_nothing(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())
        conn = recorded.connection()
        conn.execute("DELETE FROM node_run_replay_snapshots")
        conn.commit()
        conn.close()

        with pytest.raises(ReplayRefused) as refused:
            recorded.replay("draft")

        assert refused.value.reason_code == "no_replay_snapshot"
        comparison = recorded.comparison({"comparison_id": _only_comparison_id(recorded)})
        assert comparison["status"] == "refused"
        assert comparison["refusal_reason"].startswith("no_replay_snapshot")
        assert comparison["samples"] == []
        assert recorded.replay_node_runs({"run_id": _only_run_id(recorded)}) == []

    def test_a_missing_comparison_row_is_a_worker_error(self, tmp_path, monkeypatch) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())

        with pytest.raises(ReplayWorkerError, match="no replay comparison"):
            run_replay(
                recorded.db_path,
                "unknown-run",
                recorded.node_run_ids["draft"],
                1,
                None,
                workspace_root=recorded.workspace,
                pipeline_path=recorded.pipeline_path,
            )

    def test_the_worker_command_exits_3_with_a_machine_readable_refusal(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        recorded = _Recorded(tmp_path, monkeypatch, _agent_nodes())
        conn = recorded.connection()
        conn.execute("DELETE FROM node_run_replay_snapshots")
        conn.commit()
        conn.close()
        replay = recorded.new_replay("draft")
        command = build_replay_worker_command(
            recorded.pipeline_path,
            recorded.workspace,
            recorded.db_path,
            replay["run_id"],
            recorded.node_run_ids["draft"],
            2,
        )
        assert command[3] == "replay"
        monkeypatch.setattr("sys.argv", ["artalized-engine", *command[3:]])

        with pytest.raises(SystemExit) as exit_info:
            cli.main()

        assert exit_info.value.code == 3
        stderr_line = next(
            line for line in capsys.readouterr().err.splitlines() if line.startswith("replay_")
        )
        payload = json.loads(stderr_line.removeprefix("replay_refused: "))
        assert payload["reason_code"] == "no_replay_snapshot"

    def test_the_worker_command_carries_the_optional_arguments(self, tmp_path) -> None:
        command = build_replay_worker_command(
            tmp_path / "p.yaml",
            tmp_path,
            tmp_path / "state.db",
            "run-1",
            "node-run-1",
            4,
            patch_blob_ref="blob:sha256:abc",
            definition_hash_b="hash-b",
            pack="demo",
        )
        assert command[command.index("--samples") + 1] == "4"
        assert command[command.index("--patch-blob") + 1] == "blob:sha256:abc"
        assert command[command.index("--definition-hash-b") + 1] == "hash-b"
        assert command[command.index("--pack") + 1] == "demo"


class TestRecordedHitlReplies:
    def _record(self, tmp_path, monkeypatch, asks: int, answers: list[str]) -> _Recorded:
        nodes = {
            "ask": {
                "type": "script",
                "script": _asking_script(asks),
                "interactive": True,
                "side_effects": "none",
            }
        }
        return _Recorded(tmp_path, monkeypatch, nodes, hitl_answers=answers)

    def test_recorded_replies_are_served_in_order(self, tmp_path, monkeypatch) -> None:
        recorded = self._record(tmp_path, monkeypatch, 2, ["first", "second"])

        replay = recorded.replay("ask")

        comparison = recorded.comparison(replay)
        assert [s["outcome"] for s in comparison["samples"]] == ["completed", "completed"]
        assert comparison["fidelity"]["hitl_replies"]["status"] == "exact"
        conn = recorded.connection()
        try:
            answered = [
                row[0]
                for row in conn.execute(
                    "SELECT response FROM hitl_items WHERE run_id = ? ORDER BY created_at, rowid",
                    (replay["run_id"],),
                )
            ]
        finally:
            conn.close()
        assert answered == ["first", "second", "first", "second"]

    def test_a_sample_asking_for_more_replies_than_recorded_ends_hitl_diverged(
        self, tmp_path, monkeypatch
    ) -> None:
        recorded = self._record(tmp_path, monkeypatch, 2, ["first", "second"])
        recorded.rewrite_pipeline(
            {
                "ask": {
                    "type": "script",
                    "script": _asking_script(3),
                    "interactive": True,
                    "side_effects": "none",
                }
            }
        )

        replay = recorded.replay("ask")

        comparison = recorded.comparison(replay)
        assert {s["outcome"] for s in comparison["samples"]} == {"hitl_diverged"}
        assert comparison["fidelity"]["hitl_replies"]["status"] == "not_reproduced"
        assert "hitl_diverged" in comparison["fidelity"]["hitl_replies"]["detail"]
        assert {row["status"] for row in recorded.replay_node_runs(replay)} == {"failed"}


class TestRecordedGhResponses:
    def test_only_recorded_gh_shell_calls_become_stub_answers(self) -> None:
        results = [
            RecordedToolResult("1", "Bash", {"command": "gh issue create --title x"}, "url", False),
            RecordedToolResult("2", "Bash", {"command": "ls"}, "files", False),
            RecordedToolResult("3", "mcp__tracker__create", {}, "ticket", False),
            RecordedToolResult("4", "Bash", {"command": "gh pr view 3"}, "boom", True),
        ]

        responses = recorded_gh_responses(results)

        assert [r["stdout"] for r in responses] == ["url", "boom"]
        assert [r["exit"] for r in responses] == [0, 1]
        assert re.search(responses[0]["match"], "issue create --title x")
