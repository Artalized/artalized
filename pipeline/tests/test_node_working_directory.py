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

"""A per-node working directory for agent nodes (REQ-PIPELINE-126 AC-005).

The agent starts in the directory its ``working_directory`` expression resolves to,
a path outside the workspace is refused before the node starts, and the agent of a
pipeline a ``pipeline`` node calls starts in the caller's directory the same way.
The assistant under test reads ``marker.txt`` relative to its start directory: the
first file an agent reads by a relative path resolves where the agent started.
"""

from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.assistant_backends import (
    AgentInvocation,
    AgentRouterInvocation,
    AssistantBackend,
    BackendCapabilities,
    registered_backend,
)
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.runner import NodeExecutionError

_BACKEND_NAME = "marker-reader"


class MarkerReadingBackend(AssistantBackend):
    """An assistant whose only action is reading ``marker.txt`` from where it started."""

    name = _BACKEND_NAME
    capabilities = BackendCapabilities(
        records_sessions=False, requires_agent_directory=False, execution="subprocess"
    )

    def __init__(self) -> None:
        self.started_in: dict[str, Path] = {}
        self.first_read: dict[str, str] = {}

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        self.started_in[inv.node.id] = inv.exec_cwd
        text = (inv.exec_cwd / "marker.txt").read_text()
        self.first_read[inv.node.id] = text
        return text, None

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        raise NotImplementedError


@pytest.fixture
def backend():
    double = MarkerReadingBackend()
    with registered_backend(double):
        yield double


@pytest.fixture
def checkouts(tmp_path) -> tuple[Path, Path]:
    """The directory the run launches in, and a worktree beside it, each with its own marker."""
    launch = tmp_path / "launch"
    worktree = tmp_path / "worktrees" / "feature"
    for directory, marker in ((launch, "from-launch"), (worktree, "from-worktree")):
        directory.mkdir(parents=True)
        (directory / "marker.txt").write_text(marker)
    return launch, worktree


def _write_callee(workspace: Path, nodes: dict, inputs: dict | None = None) -> None:
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    body: dict = {"id": "callee", "nodes": nodes}
    if inputs:
        body["inputs"] = inputs
    (pipelines / "callee.yaml").write_text(yaml.dump({"pipeline": body}))
    h.write_binding(workspace, "callee", "default", {}, ai_tool=_BACKEND_NAME)


def _run(tmp_path, nodes: dict, launch: Path, pipeline_id: str, **initial_inputs: str):
    h.write_model_mapping(tmp_path)
    h.write_binding(tmp_path, "test-pipeline", "default", {}, ai_tool=_BACKEND_NAME)
    config = h.minimal_pipeline(
        nodes,
        inputs={"checkout": {"type": "text", "label": "checkout", "source": "external"}},
    )
    pipeline_path = h.write_pipeline(tmp_path, config)
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    run_pipeline(
        pipeline_id,
        pipeline_path,
        tmp_path,
        store,
        exec_root=launch,
        initial_inputs=initial_inputs,
    )
    return store


def _agent(**extra) -> dict:
    return {"type": "agent", "prompt": "read the marker", **extra}


class TestAnAgentStartsInItsWorkingDirectory:
    def test_an_agent_with_no_working_directory_starts_in_the_launch_directory(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, _ = checkouts

        _run(tmp_path, {"reader": _agent()}, launch, "pipe-wd-default", checkout="unused")

        assert backend.started_in["reader"] == launch
        assert backend.first_read["reader"] == "from-launch"

    def test_the_agent_starts_in_the_worktree_its_expression_resolves_to(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, worktree = checkouts
        nodes = {"reader": _agent(working_directory="${pipeline.checkout}")}

        _run(tmp_path, nodes, launch, "pipe-wd-agent", checkout=str(worktree))

        assert backend.started_in["reader"] == worktree.resolve()
        assert backend.first_read["reader"] == "from-worktree"

    def test_a_relative_path_is_taken_against_the_launch_directory(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, worktree = checkouts
        (launch / "nested").mkdir()
        (launch / "nested" / "marker.txt").write_text("from-nested")
        nodes = {"reader": _agent(working_directory="${pipeline.checkout}")}

        _run(tmp_path, nodes, launch, "pipe-wd-relative", checkout="nested")

        assert backend.first_read["reader"] == "from-nested"

    def test_the_directory_can_come_from_an_upstream_node_output(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, worktree = checkouts
        nodes = {
            "locate": {
                "type": "script",
                "command": f"echo 'WHERE={worktree}'",
                "outputs": {"WHERE": {"type": "string"}},
            },
            "reader": _agent(
                working_directory="${nodes.locate.WHERE}",
                input={"where": "${nodes.locate.WHERE}"},
            ),
        }

        _run(tmp_path, nodes, launch, "pipe-wd-upstream", checkout="unused")

        assert backend.first_read["reader"] == "from-worktree"


class TestAPathOutsideTheWorkspaceIsRefused:
    def test_a_resolved_path_outside_the_workspace_fails_the_node_before_the_agent_starts(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, _ = checkouts
        outside = tmp_path.parent / f"{tmp_path.name}-outside"
        outside.mkdir()
        (outside / "marker.txt").write_text("from-outside")
        nodes = {"reader": _agent(working_directory="${pipeline.checkout}")}

        with pytest.raises(NodeExecutionError, match="outside the workspace"):
            _run(tmp_path, nodes, launch, "pipe-wd-outside", checkout=str(outside))

        assert backend.started_in == {}

    def test_a_path_that_climbs_out_through_dot_dot_is_refused(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, _ = checkouts
        nodes = {"reader": _agent(working_directory="${pipeline.checkout}")}

        with pytest.raises(NodeExecutionError, match="outside the workspace"):
            _run(tmp_path, nodes, launch, "pipe-wd-dotdot", checkout="../../..")

        assert backend.started_in == {}

    def test_a_missing_directory_is_refused(self, tmp_path, backend, checkouts) -> None:
        launch, _ = checkouts
        nodes = {"reader": _agent(working_directory="${pipeline.checkout}")}

        with pytest.raises(NodeExecutionError, match="not a directory"):
            _run(tmp_path, nodes, launch, "pipe-wd-missing", checkout=str(tmp_path / "gone"))

    def test_a_literal_absolute_path_outside_the_workspace_is_refused_at_startup(
        self, tmp_path
    ) -> None:
        h.write_model_mapping(tmp_path)
        nodes = {"reader": _agent(working_directory="/etc")}
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError, match="outside the workspace"):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestTheAgentOfACalledPipelineStartsInTheCallersDirectory:
    def test_a_pipeline_node_hands_its_directory_to_every_agent_of_the_callee(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, worktree = checkouts
        _write_callee(tmp_path, {"callee_reader": _agent()})
        nodes = {
            "reader": _agent(working_directory="${pipeline.checkout}"),
            "call": {
                "type": "pipeline",
                "pipeline": "callee",
                "working_directory": "${pipeline.checkout}",
            },
        }

        _run(tmp_path, nodes, launch, "pipe-wd-callee", checkout=str(worktree))

        assert backend.first_read["reader"] == "from-worktree"
        assert backend.first_read["callee_reader"] == "from-worktree"

    def test_a_callee_agent_takes_the_directory_the_caller_binds_as_an_input(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, worktree = checkouts
        _write_callee(
            tmp_path,
            {"callee_reader": _agent(working_directory="${pipeline.checkout}")},
            inputs={"checkout": {"type": "text", "label": "checkout", "source": "external"}},
        )
        nodes = {
            "call": {
                "type": "pipeline",
                "pipeline": "callee",
                "inputs": {"checkout": "${pipeline.checkout}"},
            },
        }

        _run(tmp_path, nodes, launch, "pipe-wd-callee-input", checkout=str(worktree))

        assert backend.first_read["callee_reader"] == "from-worktree"

    def test_a_callee_without_a_directory_stays_in_the_launch_directory(
        self, tmp_path, backend, checkouts
    ) -> None:
        launch, worktree = checkouts
        _write_callee(tmp_path, {"callee_reader": _agent()})
        nodes = {"call": {"type": "pipeline", "pipeline": "callee"}}

        _run(tmp_path, nodes, launch, "pipe-wd-callee-default", checkout=str(worktree))

        assert backend.first_read["callee_reader"] == "from-launch"


class TestWorkingDirectoryIsRefusedWhereItCannotWork:
    def test_a_script_node_cannot_declare_one(self, tmp_path) -> None:
        h.write_model_mapping(tmp_path)
        nodes = {"step": {"type": "script", "script": "echo", "working_directory": "/tmp"}}
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError, match="'agent' and 'pipeline' nodes only"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_an_empty_value_is_refused(self, tmp_path) -> None:
        nodes = {"reader": _agent(working_directory="")}
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises((ValueError, PipelineStartupError), match="working_directory"):
            load_pipeline_config(pipeline_path, workspace_root=tmp_path)
