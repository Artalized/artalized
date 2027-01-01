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

"""Replay preflight: refusals, dispatch class, environments and fidelity (REQ-PIPELINE-108)."""

import hashlib
import json
import sqlite3
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline import replay_preflight
from artalized_pipeline.binding import Binding
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.history_blobs import (
    DEFAULT_BLOB_THRESHOLD_BYTES,
    blob_digest_of,
    blob_path,
    blob_root_for,
)
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.replay_environment import (
    RecordedResponseUnavailable,
    external_environment,
    extract_recorded_tool_results,
    none_environment,
    serving_for_route,
    workspace_environment,
)
from artalized_pipeline.replay_fidelity import (
    EXACT,
    NOT_REPRODUCED,
    PART_EXTERNAL_RESPONSES,
    PART_HITL_REPLIES,
    PART_RENDERED_PROMPT,
    PART_SERVED_MODEL,
    SUBSTITUTED,
)
from artalized_pipeline.replay_preflight import (
    REFUSAL_CODES,
    ReplayRefused,
    classify_dispatch,
    preflight,
)
from artalized_pipeline.replay_snapshot import capture_workspace_diff
from tests._agent_run_harness import TOOL_NAME, run_agent_pipeline
from tests._helpers import register_cli_double, write_model_mapping

_GIT_IDENTITY = ["-c", "user.name=t", "-c", "user.email=t@t"]
_PIPELINE_ID = "agent-run-test"

_RESULT_EVENT = {
    "type": "result",
    "subtype": "success",
    "is_error": False,
    "result": "done",
    "session_id": "sess-first",
    "model": "claude-old-model",
    "total_cost_usd": 0.001,
    "usage": {"input_tokens": 3, "output_tokens": 4},
}
_DOUBLE = f"import json\nprint(json.dumps({_RESULT_EVENT!r}))\n"

_RECORDED_STREAM = "\n".join(
    json.dumps(event)
    for event in (
        {
            "type": "assistant",
            "message": {
                "content": [
                    {
                        "type": "tool_use",
                        "id": "toolu_1",
                        "name": "mcp__github__create_issue",
                        "input": {"title": "bug"},
                    }
                ]
            },
        },
        {
            "type": "user",
            "message": {
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_1",
                        "content": [{"type": "text", "text": "issue #7 created"}],
                    }
                ]
            },
        },
    )
)


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double(TOOL_NAME):
        yield


class _Execution:
    """A recorded pipeline run and the handles a replay test needs."""

    def __init__(self, tmp_path: Path, monkeypatch, nodes: dict) -> None:
        self.workspace = tmp_path / "workspace"
        write_model_mapping(self.workspace, {"haiku": "claude-old-model"})
        self.store, self.run_id = run_agent_pipeline(tmp_path, monkeypatch, nodes, _DOUBLE)
        self.db_path = self.workspace / "state.db"
        self.pipeline_path = self.workspace / f"{_PIPELINE_ID}.yaml"
        self.config = validate_pipeline_startup(self.workspace, self.pipeline_path)
        self.node_run_ids = {
            row["node_id"]: row["id"] for row in self.store.list_node_runs(self.run_id)
        }

    def node(self, node_id: str) -> PipelineNode:
        return next(node for node in self.config.nodes if node.id == node_id)

    def execute(self, sql: str, *parameters) -> None:
        conn = sqlite3.connect(self.db_path)
        conn.execute(sql, parameters)
        conn.commit()
        conn.close()

    def preflight(self, node_id: str, **keywords):
        conn = sqlite3.connect(self.db_path)
        try:
            return preflight(
                conn,
                blob_root_for(self.db_path),
                self.node_run_ids[node_id],
                self.config,
                self.node(node_id),
                workspace_root=self.workspace,
                pipeline_path=self.pipeline_path,
                **keywords,
            )
        finally:
            conn.close()

    def table_counts(self) -> dict[str, int]:
        conn = sqlite3.connect(self.db_path)
        try:
            return {
                table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("runs", "node_runs", "node_run_replay_snapshots", "node_run_usage")
            }
        finally:
            conn.close()

    def record_stream(self, node_id: str) -> None:
        self.execute(
            "UPDATE node_run_transcripts SET transcript = ? WHERE node_run_id = ?",
            _RECORDED_STREAM,
            self.node_run_ids[node_id],
        )


def _nodes(**side_effects: str) -> dict:
    nodes: dict = {
        "prep": {"type": "script", "script": "printf ok"},
        "report": {"type": "agent", "prompt": "Summarise.", "model": "haiku"},
    }
    for node_id, value in side_effects.items():
        nodes[node_id]["side_effects"] = value
    return nodes


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *_GIT_IDENTITY, *args], cwd=root, capture_output=True, text=True, check=True
    ).stdout


def _tree_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if ".git" in path.relative_to(root).parts or not path.is_file():
            continue
        digest.update(str(path.relative_to(root)).encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


class TestRefusals:
    def test_every_refusal_code_is_stable(self) -> None:
        assert {
            "no_replay_snapshot",
            "snapshot_pruned",
            "structural_node",
            "external_without_recorded_responses",
            "source_not_terminal",
        } <= set(REFUSAL_CODES)
        refusal = ReplayRefused("snapshot_pruned", "gone")
        assert (refusal.reason_code, refusal.reason) == ("snapshot_pruned", "gone")

    def test_execution_that_predates_capture_is_refused_and_nothing_is_created(
        self, tmp_path, monkeypatch
    ) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(prep="none"))
        execution.execute("DELETE FROM node_run_replay_snapshots")
        before = execution.table_counts()
        files_before = sorted(p for p in execution.workspace.rglob("*"))

        with pytest.raises(ReplayRefused) as refused:
            execution.preflight("prep")

        assert refused.value.reason_code == "no_replay_snapshot"
        assert "no replay snapshot" in refused.value.reason
        assert execution.table_counts() == before
        assert sorted(p for p in execution.workspace.rglob("*")) == files_before

    def test_pruned_snapshot_is_refused_and_names_the_part(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(prep="none"))
        execution.execute("UPDATE node_run_replay_snapshots SET pruned = 1")
        before = execution.table_counts()

        with pytest.raises(ReplayRefused) as refused:
            execution.preflight("prep")

        assert refused.value.reason_code == "snapshot_pruned"
        assert "rendered_prompt" in refused.value.reason
        assert execution.table_counts() == before

    def test_missing_prompt_blob_is_refused_as_pruned(self, tmp_path, monkeypatch) -> None:
        nodes = _nodes(report="none")
        nodes["report"]["additional_context"] = "x" * (DEFAULT_BLOB_THRESHOLD_BYTES + 4096)
        execution = _Execution(tmp_path, monkeypatch, nodes)
        conn = sqlite3.connect(execution.db_path)
        stored = conn.execute(
            "SELECT rendered_prompt FROM node_run_replay_snapshots WHERE node_run_id = ?",
            (execution.node_run_ids["report"],),
        ).fetchone()[0]
        conn.close()
        digest = blob_digest_of(stored)
        assert digest is not None
        blob_path(blob_root_for(execution.db_path), digest).unlink()

        with pytest.raises(ReplayRefused) as refused:
            execution.preflight("report")

        assert refused.value.reason_code == "snapshot_pruned"
        assert "rendered_prompt" in refused.value.reason

    def test_running_source_execution_is_refused(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(prep="none"))
        execution.execute(
            "UPDATE node_runs SET status = 'running' WHERE id = ?", execution.node_run_ids["prep"]
        )

        with pytest.raises(ReplayRefused) as refused:
            execution.preflight("prep")

        assert refused.value.reason_code == "source_not_terminal"

    def test_structural_node_is_refused(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(prep="none"))
        structural = PipelineNode(id="gate", type=NodeType.MERGE)
        conn = sqlite3.connect(execution.db_path)
        try:
            with pytest.raises(ReplayRefused) as refused:
                preflight(
                    conn,
                    blob_root_for(execution.db_path),
                    execution.node_run_ids["prep"],
                    execution.config,
                    structural,
                )
        finally:
            conn.close()

        assert refused.value.reason_code == "structural_node"

    def test_external_script_without_a_recording_is_refused(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes())
        before = execution.table_counts()

        with pytest.raises(ReplayRefused) as refused:
            execution.preflight("prep")

        assert refused.value.reason_code == "external_without_recorded_responses"
        assert "mock" in refused.value.reason
        assert execution.table_counts() == before

    def test_external_agent_without_recording_or_mock_profile_is_refused(
        self, tmp_path, monkeypatch
    ) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes())

        with pytest.raises(ReplayRefused) as refused:
            execution.preflight("report")

        assert refused.value.reason_code == "external_without_recorded_responses"


class TestDispatchClass:
    @pytest.mark.parametrize(
        ("node_type", "ai_tool", "expected"),
        [
            (NodeType.AGENT, TOOL_NAME, "sampled"),
            (NodeType.REVIEW, TOOL_NAME, "sampled"),
            (NodeType.AGENT_ROUTER, TOOL_NAME, "sampled"),
            (NodeType.AGENT_ROUTER, "noop", "single"),
            (NodeType.AGENT_ROUTER, "scripted", "single"),
            (NodeType.AGENT_ROUTER, None, "single"),
            (NodeType.SCRIPT, TOOL_NAME, "single"),
        ],
    )
    def test_executable_types(self, node_type, ai_tool, expected) -> None:
        binding = Binding(pipeline="p", profile="default", ai_tool=ai_tool)

        assert classify_dispatch(PipelineNode(id="n", type=node_type), binding) == expected

    @pytest.mark.parametrize(
        "node_type",
        [NodeType.START, NodeType.WATCH, NodeType.MERGE, NodeType.FAN_OUT, NodeType.PIPELINE],
    )
    def test_structural_types_are_refused(self, node_type) -> None:
        with pytest.raises(ReplayRefused) as refused:
            classify_dispatch(PipelineNode(id="n", type=node_type), None)

        assert refused.value.reason_code == "structural_node"

    def test_every_node_type_is_classified_or_refused(self) -> None:
        outcomes = {}
        for node_type in NodeType:
            try:
                outcomes[node_type] = classify_dispatch(
                    PipelineNode(id="n", type=node_type),
                    Binding(pipeline="p", profile="default", ai_tool=TOOL_NAME),
                )
            except ReplayRefused as refused:
                outcomes[node_type] = refused.reason_code

        assert len(outcomes) == len(NodeType)
        assert sorted(set(outcomes.values())) == ["sampled", "single", "structural_node"]

    def test_plan_carries_the_dispatch_class(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(prep="none", report="none"))

        assert execution.preflight("prep").dispatch == "single"
        assert execution.preflight("report").dispatch == "sampled"


@pytest.fixture
def two_commit_checkout(tmp_path):
    """A checkout recorded dirty on C1 whose live branch has since moved on to C2."""
    root = tmp_path / "checkout"
    root.mkdir()
    _git(root, "init", "-q")
    (root / "tracked.txt").write_text("base\n")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "c1")
    first = _git(root, "rev-parse", "HEAD").strip()
    (root / "tracked.txt").write_text("modified\n")
    (root / "untracked.txt").write_text("new\n")
    diff = capture_workspace_diff(root)
    assert diff
    _git(root, "checkout", "-q", "--", "tracked.txt")
    (root / "untracked.txt").unlink()
    (root / "tracked.txt").write_text("c2\n")
    _git(root, "commit", "-q", "-am", "c2")
    return root, first, diff


class TestWorkspaceEnvironment:
    def test_worktree_sits_at_the_recorded_commit_with_the_diff_applied(
        self, two_commit_checkout, tmp_path
    ) -> None:
        root, first, diff = two_commit_checkout
        live_head = _git(root, "rev-parse", "HEAD").strip()
        scratch_root = tmp_path / "scratch"

        with workspace_environment(root, first, diff, scratch_root) as environment:
            worktree = environment.workdir
            assert _git(worktree, "rev-parse", "HEAD").strip() == first
            assert (worktree / "tracked.txt").read_text() == "modified\n"
            assert (worktree / "untracked.txt").read_text() == "new\n"
            assert environment.workspace_fidelity.status == EXACT

        assert not worktree.exists()
        assert _git(root, "worktree", "list").strip().count("\n") == 0
        assert _git(root, "rev-parse", "HEAD").strip() == live_head
        assert (root / "tracked.txt").read_text() == "c2\n"

    def test_worktree_is_removed_when_the_body_raises(self, two_commit_checkout, tmp_path) -> None:
        root, first, diff = two_commit_checkout
        captured = {}

        with pytest.raises(RuntimeError):
            with workspace_environment(root, first, diff, tmp_path / "scratch") as environment:
                captured["worktree"] = environment.workdir
                raise RuntimeError("sample failed")

        assert not captured["worktree"].exists()
        assert _git(root, "worktree", "list").strip().count("\n") == 0

    def test_diff_that_does_not_apply_is_refused_and_cleaned_up(
        self, two_commit_checkout, tmp_path
    ) -> None:
        root, first, _diff = two_commit_checkout
        stale_diff = (
            "diff --git a/tracked.txt b/tracked.txt\n"
            "--- a/tracked.txt\n+++ b/tracked.txt\n@@ -1 +1 @@\n-never there\n+x\n"
        )

        with pytest.raises(ReplayRefused) as refused:
            with workspace_environment(root, first, stale_diff, tmp_path / "scratch"):
                pytest.fail("the body must not run")

        assert refused.value.reason_code == "workspace_diff_not_applicable"
        assert _git(root, "worktree", "list").strip().count("\n") == 0

    def test_unknown_commit_is_refused(self, two_commit_checkout, tmp_path) -> None:
        root, _first, diff = two_commit_checkout

        with pytest.raises(ReplayRefused) as refused:
            with workspace_environment(root, "0" * 40, diff, tmp_path / "scratch"):
                pytest.fail("the body must not run")

        assert refused.value.reason_code == "workspace_commit_unavailable"


class TestNoneEnvironment:
    def test_none_env_never_writes_the_real_checkout(self, two_commit_checkout, tmp_path) -> None:
        root, first, diff = two_commit_checkout
        status_before = _git(root, "status", "--porcelain")
        head_before = _git(root, "rev-parse", "HEAD")
        digest_before = _tree_digest(root)

        with none_environment(root, first, diff, tmp_path / "scratch") as environment:
            (environment.workdir / "written-by-node.txt").write_text("scratch only\n")
            _git(environment.workdir, "commit", "-q", "--allow-empty", "-m", "in scratch")
            assert (environment.workdir / "tracked.txt").read_text() == "modified\n"
            assert environment.db_path.is_relative_to(environment.scratch)
            assert environment.environment["GIT_CONFIG_KEY_0"] == "protocol.allow"
            scratch = environment.scratch

        assert not scratch.exists()
        assert _git(root, "status", "--porcelain") == status_before
        assert _git(root, "rev-parse", "HEAD") == head_before
        assert _tree_digest(root) == digest_before
        assert not (root / "written-by-node.txt").exists()

    def test_workspace_that_is_not_a_checkout_is_refused(self, tmp_path) -> None:
        plain = tmp_path / "plain"
        plain.mkdir()
        scratch_root = tmp_path / "scratch"

        with pytest.raises(ReplayRefused) as refused:
            with none_environment(plain, None, None, scratch_root):
                pytest.fail("the body must not run")

        assert refused.value.reason_code == "workspace_commit_unavailable"
        assert list(scratch_root.iterdir()) == []

    def test_commit_missing_from_the_checkout_is_a_reported_substitution(
        self, two_commit_checkout, tmp_path
    ) -> None:
        root, _first, diff = two_commit_checkout

        with none_environment(root, "f" * 40, diff, tmp_path / "scratch") as environment:
            assert environment.workspace_fidelity.status == SUBSTITUTED
            assert "f" * 40 in environment.workspace_fidelity.detail
            assert (environment.workdir / "tracked.txt").read_text() == "c2\n"


class TestExternalEnvironment:
    def test_recorded_transcript_results_are_extracted_in_order(self) -> None:
        results = extract_recorded_tool_results([{"transcript": _RECORDED_STREAM}])

        assert [(r.tool_name, r.tool_input, r.content) for r in results] == [
            ("mcp__github__create_issue", {"title": "bug"}, "issue #7 created")
        ]

    def test_external_agent_with_a_recording_uses_recorded_responses(
        self, tmp_path, monkeypatch
    ) -> None:
        live_calls = []
        monkeypatch.setattr(
            replay_preflight, "mock_bound_skills", lambda *_a: live_calls.append("mock") or {}
        )
        execution = _Execution(tmp_path, monkeypatch, _nodes())
        execution.record_stream("report")
        _git(execution.workspace, "init", "-q")
        _git(execution.workspace, "commit", "-q", "--allow-empty", "-m", "base")

        plan = execution.preflight("report")

        assert plan.external_route == "recorded"
        assert plan.fidelity.entries[PART_EXTERNAL_RESPONSES].status == EXACT
        serving = serving_for_route(plan.external_route, plan.recorded_tool_results)
        with external_environment(
            execution.workspace, None, None, serving, tmp_path / "scratch"
        ) as environment:
            served = environment.external.responder.serve("mcp__github__create_issue")
            assert served.content == "issue #7 created"
            with pytest.raises(RecordedResponseUnavailable):
                environment.external.responder.serve("mcp__github__create_issue")
        assert live_calls == []

    def test_external_agent_in_a_pipeline_with_mock_uses_mock(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes())
        monkeypatch.setattr(
            replay_preflight, "mock_bound_skills", lambda *_a: {"report": ("skill", None)}
        )

        plan = execution.preflight("report")

        assert plan.external_route == "mock"
        entry = plan.fidelity.entries[PART_EXTERNAL_RESPONSES]
        assert entry.status == SUBSTITUTED
        assert "mock profile" in entry.detail
        assert serving_for_route("mock", ()).binding_profile == "mock"

    def test_mock_route_is_agent_only(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes())
        monkeypatch.setattr(
            replay_preflight, "mock_bound_skills", lambda *_a: {"prep": ("skill", None)}
        )

        with pytest.raises(ReplayRefused) as refused:
            execution.preflight("prep")

        assert refused.value.reason_code == "external_without_recorded_responses"


class TestFidelity:
    def test_model_no_longer_served_is_substituted_not_refused(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(report="none"))
        write_model_mapping(execution.workspace, {"haiku": "claude-new-model"})

        plan = execution.preflight("report")

        entry = plan.fidelity.entries[PART_SERVED_MODEL]
        assert entry.status == SUBSTITUTED
        assert "claude-old-model" in entry.detail
        assert "claude-new-model" in entry.detail

    def test_unchanged_model_and_unaffected_parts_are_exact(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(report="none"))
        write_model_mapping(execution.workspace, {"haiku": "claude-old-model"})

        report = execution.preflight("report").fidelity

        assert report.entries[PART_SERVED_MODEL].status == EXACT
        assert report.entries[PART_RENDERED_PROMPT].status == EXACT
        assert report.entries[PART_EXTERNAL_RESPONSES].status == EXACT
        assert {entry.status for entry in report.entries.values()} == {EXACT}

    def test_script_node_invokes_no_model(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(prep="none"))

        entry = execution.preflight("prep").fidelity.entries[PART_SERVED_MODEL]

        assert (entry.status, entry.detail) == (EXACT, "node invokes no model")

    def test_hitl_divergence_marks_replies_not_reproduced(self, tmp_path, monkeypatch) -> None:
        execution = _Execution(tmp_path, monkeypatch, _nodes(report="none"))
        report = execution.preflight("report").fidelity

        diverged = report.with_hitl_diverged(asked=2, recorded=1)

        assert diverged.entries[PART_HITL_REPLIES].status == NOT_REPRODUCED
        assert report.entries[PART_HITL_REPLIES].status == EXACT
        assert diverged.to_dict()[PART_HITL_REPLIES]["status"] == "not_reproduced"
        json.dumps(diverged.to_dict())
