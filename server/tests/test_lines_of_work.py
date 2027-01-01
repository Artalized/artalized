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

"""Tests for line-of-work grouping (REQ-PLATFORM-059)."""

import json
import logging
from pathlib import Path

import pytest

from artalized_server.lines_of_work import compute_lines_of_work

KEY_PATTERN = r"^([A-Z]+-[A-Z]+-\d+)"
STAGES = [
    {"name": "plan", "pipelines": ["plan-pipe"]},
    {"name": "build", "pipelines": ["build-pipe"]},
    {"name": "ship", "pipelines": ["ship-pipe", "ship-alt"]},
]


def _write_pack(workspace: Path, line_of_work: dict | None, name: str = "demo") -> None:
    pack = workspace / ".artalized" / "packs" / name
    (pack / "pipelines").mkdir(parents=True)
    manifest = {"name": name}
    if line_of_work is not None:
        manifest["line_of_work"] = line_of_work
    (pack / "manifest.json").write_text(json.dumps(manifest))
    for pipeline_id in ("plan-pipe", "build-pipe", "ship-pipe", "ship-alt", "other"):
        (pack / "pipelines" / f"{pipeline_id}.yaml").write_text("name: x\n")


@pytest.fixture
def workspace(tmp_path):
    root = tmp_path / "ws"
    root.mkdir()
    _write_pack(
        root,
        {
            "key": {"from": "input", "name": "item", "pattern": KEY_PATTERN},
            "key_overrides": {"ship-alt": {"from": "context", "name": "branch"}},
            "stages": STAGES,
            "edges": {"from": "input", "name": "depends_on"},
        },
    )
    return root


def _run(workspace, run_id, pipeline, *, status="completed", start="2026-01-01T00:00:00Z", **extra):
    run = {
        "id": run_id,
        "pipeline_id": f"pid-{pipeline}",
        "run_number": extra.pop("run_number", 1),
        "status": status,
        "start_timestamp": start,
        "end_timestamp": extra.pop("end", None),
        "trigger_metadata": json.dumps(extra.pop("inputs", {})),
        "invocation_context": json.dumps(extra.pop("context", {})),
        "pipeline_config": extra.pop("config", f"demo:pipelines/{pipeline}.yaml"),
        "workspace_path": str(workspace),
        "has_open_hitl": extra.pop("hitl", False),
        "last_node_transition": extra.pop("transition", None),
    }
    assert not extra
    return run


def _by_id(lines):
    return {line["line_id"]: line for line in lines}


def test_groups_by_input_key_with_pattern_normalisation(workspace):
    runs = [
        _run(workspace, "r1", "plan-pipe", inputs={"item": "REQ-AA-001-slug"}),
        _run(
            workspace,
            "r2",
            "build-pipe",
            inputs={"item": "REQ-AA-001"},
            start="2026-01-02T00:00:00Z",
        ),
        _run(workspace, "r3", "plan-pipe", inputs={"item": "REQ-AA-002"}),
    ]
    lines = _by_id(compute_lines_of_work(runs))
    assert set(lines) == {"demo:REQ-AA-001", "demo:REQ-AA-002"}
    line = lines["demo:REQ-AA-001"]
    assert [r["run_id"] for r in line["runs"]] == ["r2", "r1"]
    assert line["key"] == "REQ-AA-001"
    assert line["stages"] == ["plan", "build", "ship"]
    assert line["current_stage"] == "build"


def test_context_key_override_and_list_input_first_token(workspace):
    runs = [
        _run(workspace, "r1", "plan-pipe", inputs={"item": "REQ-AA-001, REQ-AA-009"}),
        _run(workspace, "r2", "ship-alt", context={"branch": "REQ-AA-001"}),
    ]
    lines = compute_lines_of_work(runs)
    assert [line["line_id"] for line in lines] == ["demo:REQ-AA-001"]
    assert len(lines[0]["runs"]) == 2


def test_unresolved_key_undeclared_stage_and_non_pack_are_single_run_lines(workspace):
    runs = [
        _run(workspace, "r1", "plan-pipe", inputs={}),
        _run(workspace, "r2", "plan-pipe", inputs={"item": "no-match"}),
        _run(workspace, "r3", "other", inputs={"item": "REQ-AA-001"}),
        _run(workspace, "r4", "x", config=".artalized/pipelines/x.yaml"),
        _run(workspace, "r5", "x", config="missing:pipelines/x.yaml"),
    ]
    lines = _by_id(compute_lines_of_work(runs))
    assert set(lines) == {f"run:r{n}" for n in range(1, 6)}
    single = lines["run:r1"]
    assert single["pack"] is None and single["stages"] == [] and single["current_stage"] is None
    assert single["edges"] == []


def test_every_run_belongs_to_exactly_one_line(workspace):
    runs = [
        _run(workspace, "r1", "plan-pipe", inputs={"item": "REQ-AA-001"}),
        _run(workspace, "r2", "build-pipe", inputs={"item": "REQ-AA-001"}),
        _run(workspace, "r3", "other"),
        _run(workspace, "r4", "x", config=".artalized/pipelines/x.yaml"),
    ]
    members = [r["run_id"] for line in compute_lines_of_work(runs) for r in line["runs"]]
    assert sorted(members) == ["r1", "r2", "r3", "r4"]


def _state(workspace, *runs):
    return compute_lines_of_work(list(runs))[0]


def test_state_precedence(workspace):
    inputs = {"item": "REQ-AA-001"}
    hitl = _run(workspace, "a", "plan-pipe", status="running", inputs=inputs, hitl=True)
    failed = _run(
        workspace, "b", "build-pipe", status="failed", inputs=inputs, start="2026-01-03T00:00:00Z"
    )
    assert _state(workspace, hitl, failed)["state"] == "waiting_on_human"
    running = _run(workspace, "c", "plan-pipe", status="running", inputs=inputs)
    assert _state(workspace, running, failed)["state"] == "running"
    paused = _run(workspace, "d", "plan-pipe", status="paused", inputs=inputs)
    assert _state(workspace, paused)["state"] == "running"
    assert _state(workspace, failed)["state"] == "failed"


def test_done_only_on_final_stage_and_cancelled_is_idle(workspace):
    inputs = {"item": "REQ-AA-001"}
    mid = _run(workspace, "a", "build-pipe", inputs=inputs)
    line = _state(workspace, mid)
    assert line["state"] == "idle" and line["idle_since"] == line["last_activity"]
    final = _run(workspace, "b", "ship-pipe", inputs=inputs, start="2026-01-02T00:00:00Z")
    line = _state(workspace, mid, final)
    assert line["state"] == "done" and line["idle_since"] is None
    cancelled = _run(
        workspace, "c", "ship-pipe", status="cancelled", inputs=inputs, start="2026-01-03T00:00:00Z"
    )
    assert _state(workspace, mid, final, cancelled)["state"] == "idle"


def test_single_run_completed_is_done(workspace):
    assert _state(workspace, _run(workspace, "a", "other"))["state"] == "done"


def test_current_stage_is_latest_started_and_last_activity_includes_node_transition(workspace):
    inputs = {"item": "REQ-AA-001"}
    later = _run(workspace, "a", "plan-pipe", inputs=inputs, start="2026-01-05T00:00:00Z")
    earlier = _run(
        workspace,
        "b",
        "ship-pipe",
        inputs=inputs,
        start="2026-01-01T00:00:00Z",
        end="2026-01-02T00:00:00Z",
        transition="2026-01-09T00:00:00Z",
    )
    line = _state(workspace, later, earlier)
    assert line["current_stage"] == "plan"
    assert line["last_activity"] == "2026-01-09T00:00:00Z"


def test_worktree_prefers_worktree_then_exec_cwd(workspace):
    inputs = {"item": "REQ-AA-001"}
    both = _run(
        workspace, "a", "plan-pipe", inputs=inputs, context={"worktree": "/w", "exec_cwd": "/e"}
    )
    assert _state(workspace, both)["worktree"] == "/w"
    only_cwd = _run(workspace, "a", "plan-pipe", inputs=inputs, context={"exec_cwd": "/e"})
    assert _state(workspace, only_cwd)["worktree"] == "/e"
    assert _state(workspace, _run(workspace, "a", "plan-pipe", inputs=inputs))["worktree"] is None


def test_input_edges_with_has_runs(workspace):
    runs = [
        _run(
            workspace,
            "a",
            "plan-pipe",
            inputs={"item": "REQ-AA-001", "depends_on": "REQ-AA-002-x, REQ-AA-003"},
        ),
        _run(workspace, "b", "plan-pipe", inputs={"item": "REQ-AA-002"}),
    ]
    line = _by_id(compute_lines_of_work(runs))["demo:REQ-AA-001"]
    assert line["edges"] == [
        {"to": "demo:REQ-AA-002", "key": "REQ-AA-002", "has_runs": True},
        {"to": "demo:REQ-AA-003", "key": "REQ-AA-003", "has_runs": False},
    ]


def test_workspace_file_edges_and_path_escape_refused(tmp_path):
    root = tmp_path / "ws2"
    root.mkdir()
    _write_pack(
        root,
        {
            "key": {"from": "input", "name": "item"},
            "stages": STAGES,
            "edges": {"from": "workspace_file", "path": "reqs/**/{key}.md", "field": "depends-on"},
        },
    )
    (root / "reqs" / "cat").mkdir(parents=True)
    (root / "reqs" / "cat" / "A-1.md").write_text("---\ndepends-on: [B-2, C-3]\n---\nbody\n")
    outside = tmp_path / "secret"
    outside.mkdir()
    (outside / "D-4.md").write_text("---\ndepends-on: [X-9]\n---\n")
    (root / "reqs" / "link").symlink_to(outside)
    runs = [
        _run(root, "a", "plan-pipe", inputs={"item": "A-1"}),
        _run(root, "b", "plan-pipe", inputs={"item": "D-4"}),
        _run(root, "c", "plan-pipe", inputs={"item": "NOFILE"}),
    ]
    lines = _by_id(compute_lines_of_work(runs))
    assert [edge["key"] for edge in lines["demo:A-1"]["edges"]] == ["B-2", "C-3"]
    assert lines["demo:D-4"]["edges"] == []
    assert lines["demo:NOFILE"]["edges"] == []


def test_malformed_manifest_degrades_to_single_run_lines_with_one_warning(tmp_path, caplog):
    root = tmp_path / "ws3"
    root.mkdir()
    _write_pack(root, {"key": {"from": "bogus", "name": "item"}, "stages": STAGES})
    runs = [
        _run(root, "a", "plan-pipe", inputs={"item": "REQ-AA-001"}),
        _run(root, "b", "build-pipe", inputs={"item": "REQ-AA-001"}),
    ]
    with caplog.at_level(logging.WARNING):
        lines = compute_lines_of_work(runs)
    assert {line["line_id"] for line in lines} == {"run:a", "run:b"}
    assert len([rec for rec in caplog.records if "line_of_work" in rec.getMessage()]) == 1


def test_undeclared_pack_yields_single_run_lines(tmp_path):
    root = tmp_path / "ws4"
    root.mkdir()
    _write_pack(root, None)
    lines = compute_lines_of_work([_run(root, "a", "plan-pipe", inputs={"item": "REQ-AA-001"})])
    assert lines[0]["line_id"] == "run:a"
