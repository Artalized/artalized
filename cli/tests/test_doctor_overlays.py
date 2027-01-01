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

"""REQ-CLI-030: ``artalized doctor`` flags overlay entries that no longer match their pipeline."""

import io
import json
from argparse import Namespace
from pathlib import Path

import pytest
import yaml

from artalized_cli.commands import EXIT_RUNTIME
from artalized_cli.commands.doctor import _check_pipeline_overlays
from artalized_cli.commands.doctor import run as run_doctor
from artalized_cli.config import Config
from artalized_pipeline.engine import PipelineStartupError, load_pipeline_config
from artalized_pipeline.pipeline_overlay import overlay_file_path

PACK = "overlay-pack"
PIPELINE = "overlaid"


@pytest.fixture
def workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A workspace with an empty home so the developer's own MCP servers never leak in."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    (root / ".artalized").mkdir(parents=True)
    (root / ".mcp.json").write_text(json.dumps({"mcpServers": {"playwright": {"command": "pw"}}}))
    return root


def _write_pipeline(
    workspace: Path, nodes: dict, pipeline: str = PIPELINE, **fields: object
) -> Path:
    pipelines = workspace / ".artalized" / "packs" / PACK / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    document = {"pipeline": {"id": pipeline, "agent_environment": "isolated", "nodes": nodes}}
    document["pipeline"].update(fields)
    path = pipelines / f"{pipeline}.yaml"
    path.write_text(yaml.dump(document))
    return path


def _write_overlay(
    workspace: Path, document: dict | str, pack: str = PACK, pipeline: str = PIPELINE
) -> Path:
    path = overlay_file_path(workspace, pack, pipeline)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(document if isinstance(document, str) else yaml.dump(document))
    return path


def _agent() -> dict:
    return {"type": "agent", "contract": "c.impl"}


def _two_node_pipeline(workspace: Path, **fields: object) -> Path:
    return _write_pipeline(
        workspace,
        {"begin": {"type": "start", "run_lane": "main"}, "verify": _agent()},
        **fields,
    )


class TestNoOverlay:
    def test_a_workspace_without_overlays_produces_no_result(self, workspace: Path) -> None:
        _two_node_pipeline(workspace)

        assert _check_pipeline_overlays(workspace) == []


class TestMatchingOverlay:
    def test_all_resolving_overlays_produce_one_pass_line_with_the_count(
        self, workspace: Path
    ) -> None:
        _two_node_pipeline(workspace)
        _write_pipeline(workspace, {"verify": _agent()}, pipeline="second")
        _write_overlay(workspace, {"nodes": {"verify": {"mcp_servers": ["playwright"]}}})
        _write_overlay(workspace, {"tools": ["Read"]}, pipeline="second")

        results = _check_pipeline_overlays(workspace)

        assert [(result.name, result.passed) for result in results] == [("pipeline-overlays", True)]
        assert "2 project overlay file(s)" in results[0].detail


class TestStaleOverlay:
    def test_every_failing_entry_of_a_file_is_reported(self, workspace: Path) -> None:
        _two_node_pipeline(workspace)
        overlay = _write_overlay(
            workspace,
            {
                "mcp_servers": ["nowhere"],
                "nodes": {
                    "gone": {"tools": ["Read"]},
                    "begin": {"tools": ["Read"]},
                    "verify": {"mcp_servers": ["missing-too"], "model": ["x"]},
                },
                "unknown_field": [],
            },
        )

        (result,) = _check_pipeline_overlays(workspace)

        assert not result.passed
        assert overlay.relative_to(workspace).as_posix() in result.detail
        for expected in (
            "entry 'unknown_field'",
            "entry 'nodes.verify.model'",
            "entry 'nodes.gone' names a node id",
            "entry 'nodes.begin' targets a node that does not invoke an AI tool",
            "entry 'mcp_servers'",
            "entry 'nodes.verify.mcp_servers'",
        ):
            assert expected in result.detail

    def test_an_ambient_pipeline_refuses_mcp_servers_and_instruction_files(
        self, workspace: Path
    ) -> None:
        _two_node_pipeline(
            workspace, agent_environment="ambient", agent_environment_reason="needs the project"
        )
        _write_overlay(
            workspace,
            {"mcp_servers": ["playwright"], "nodes": {"verify": {"instruction_files": ["A.md"]}}},
        )

        (result,) = _check_pipeline_overlays(workspace)

        assert not result.passed
        assert "entry 'mcp_servers' is refused" in result.detail
        assert "entry 'nodes.verify.instruction_files' is refused" in result.detail

    def test_an_overlay_that_is_not_a_mapping_is_reported(self, workspace: Path) -> None:
        _two_node_pipeline(workspace)
        _write_overlay(workspace, "- just\n- a list\n")

        (result,) = _check_pipeline_overlays(workspace)

        assert not result.passed
        assert "must be a mapping" in result.detail

    def test_the_engine_and_doctor_name_the_same_file_and_entry(self, workspace: Path) -> None:
        pipeline_path = _two_node_pipeline(workspace)
        overlay = _write_overlay(workspace, {"nodes": {"gone": {"tools": ["Read"]}}})
        display = overlay.relative_to(workspace).as_posix()

        with pytest.raises(PipelineStartupError) as engine_refusal:
            load_pipeline_config(pipeline_path, workspace_root=workspace)
        (result,) = _check_pipeline_overlays(workspace)

        engine_message = str(engine_refusal.value).removeprefix("Pipeline cannot start — ")
        assert engine_message == (
            f"overlay '{display}' entry 'nodes.gone' names a node id pipeline "
            f"'{PIPELINE}' does not have"
        )
        assert engine_message in result.detail

    def test_a_pipeline_that_fails_to_load_is_reported_as_not_checkable(
        self, workspace: Path
    ) -> None:
        pipeline_path = _two_node_pipeline(workspace)
        pipeline_path.write_text("not: a pipeline\n")
        _write_overlay(workspace, {"tools": ["Read"]})

        (result,) = _check_pipeline_overlays(workspace)

        assert not result.passed
        assert "could not be checked" in result.detail


class TestOrphanedOverlay:
    def test_a_pack_that_is_not_installed_is_named(self, workspace: Path) -> None:
        overlay = _write_overlay(workspace, {"tools": ["Read"]}, pack="vanished-pack")

        (result,) = _check_pipeline_overlays(workspace)

        assert not result.passed
        assert overlay.relative_to(workspace).as_posix() in result.detail
        assert "pack 'vanished-pack' is not installed" in result.detail

    def test_a_pipeline_the_pack_no_longer_ships_is_named(self, workspace: Path) -> None:
        _two_node_pipeline(workspace)
        _write_overlay(workspace, {"tools": ["Read"]}, pipeline="renamed-away")

        (result,) = _check_pipeline_overlays(workspace)

        assert not result.passed
        assert f"pack '{PACK}' has no pipeline 'renamed-away'" in result.detail


class _UnreachableClient:
    status = None
    error_message = "unreachable"

    async def connect(self, timeout: float = 1.0) -> None: ...

    async def disconnect(self) -> None: ...


def _run_doctor(workspace: Path) -> tuple[int, str]:
    stdout = io.StringIO()
    exit_code = run_doctor(
        Namespace(),
        Config(server_url="ws://127.0.0.1:1"),
        client_factory=lambda _config: _UnreachableClient(),
        stdout=stdout,
        stderr=io.StringIO(),
        cwd=workspace,
    )
    return exit_code, stdout.getvalue()


class TestDoctorRun:
    def test_a_stale_overlay_is_reported_in_the_doctor_output_and_fails_it(
        self, workspace: Path
    ) -> None:
        _two_node_pipeline(workspace)
        _write_overlay(workspace, {"nodes": {"gone": {"tools": ["Read"]}}})

        exit_code, output = _run_doctor(workspace)

        assert exit_code == EXIT_RUNTIME
        assert "FAIL: Project overlay .artalized/overlays/overlay-pack/overlaid.yaml" in output
        assert "entry 'nodes.gone' names a node id" in output

    def test_the_overlay_check_follows_the_declared_packs_check(self, workspace: Path) -> None:
        _two_node_pipeline(workspace)
        _write_overlay(workspace, {"tools": ["Read"]})

        _, output = _run_doctor(workspace)

        lines = output.splitlines()
        declared = next(i for i, line in enumerate(lines) if "packs declared" in line.lower())
        overlay = next(i for i, line in enumerate(lines) if "project overlay file(s)" in line)
        assert overlay > declared

    def test_a_workspace_without_overlays_prints_no_overlay_line(self, workspace: Path) -> None:
        _two_node_pipeline(workspace)

        _, output = _run_doctor(workspace)

        assert "project overlay" not in output.lower()
