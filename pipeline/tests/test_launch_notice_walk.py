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

"""REQ-BUG-030 AC-004: does the run's profile send a reached contract to a mock workflow.

The walk follows the same tree the engine runs on one profile: the top-level pipeline, every
``pipeline`` node at any depth and the watchdog repair pipeline. It is read-only and answers
only for contracts a binding maps into the ``mock`` pseudo-pack.
"""

from pathlib import Path

import yaml

import tests._helpers as h
from artalized_pipeline.mock_workflow_walk import run_tree_reaches_mock_workflows


def _agent_node(contract: str) -> dict:
    return {"type": "agent", "contract": contract}


def _write_pipeline(workspace: Path, name: str, nodes: dict, **extra) -> Path:
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    path = pipelines / f"{name}.yaml"
    path.write_text(yaml.dump({"pipeline": {"id": name, "nodes": nodes, **extra}}))
    return path


def _bind(workspace: Path, pipeline: str, profile: str, resolve: dict[str, str]) -> None:
    h.write_binding(workspace, pipeline, profile, resolve, ai_tool="scripted")


class TestLaunchNoticeWalk:
    def test_a_top_level_contract_mapped_to_mock_is_reached(self, tmp_path):
        path = _write_pipeline(tmp_path, "top", {"brain": _agent_node("analyse")})
        _bind(tmp_path, "top", "default", {"analyse": "mock:analyse"})

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is True

    def test_a_contract_mapped_to_a_real_workflow_is_not_mock(self, tmp_path):
        path = _write_pipeline(tmp_path, "top", {"brain": _agent_node("analyse")})
        _bind(tmp_path, "top", "default", {"analyse": "example-pack:analyse"})

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is False

    def test_the_profile_decides_which_binding_is_read(self, tmp_path):
        path = _write_pipeline(tmp_path, "top", {"brain": _agent_node("analyse")})
        _bind(tmp_path, "top", "default", {"analyse": "mock:analyse"})
        _bind(tmp_path, "top", "live", {"analyse": "example-pack:analyse"})

        assert run_tree_reaches_mock_workflows(tmp_path, path, "live") is False
        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is True

    def test_a_called_pipeline_mapped_to_mock_is_reached(self, tmp_path):
        _write_pipeline(tmp_path, "leaf", {"brain": _agent_node("analyse")})
        _bind(tmp_path, "leaf", "default", {"analyse": "mock:analyse"})
        path = _write_pipeline(
            tmp_path,
            "top",
            {
                "begin": {"type": "start", "run_lane": "main"},
                "sub": {"type": "pipeline", "pipeline": "leaf"},
            },
        )

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is True

    def test_a_pipeline_two_levels_down_is_reached(self, tmp_path):
        _write_pipeline(tmp_path, "leaf", {"brain": _agent_node("analyse")})
        _bind(tmp_path, "leaf", "default", {"analyse": "mock:analyse"})
        _write_pipeline(tmp_path, "middle", {"sub": {"type": "pipeline", "pipeline": "leaf"}})
        path = _write_pipeline(tmp_path, "top", {"sub": {"type": "pipeline", "pipeline": "middle"}})

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is True

    def test_the_watchdog_repair_pipeline_is_part_of_the_tree(self, tmp_path):
        _write_pipeline(tmp_path, "repair", {"brain": _agent_node("fix")})
        _bind(tmp_path, "repair", "default", {"fix": "mock:fix"})
        path = _write_pipeline(
            tmp_path,
            "top",
            {"step": {"type": "script", "script": "scripts/x.sh"}},
            watchdog={"pipeline": "repair", "max_attempts": 1},
        )

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is True

    def test_the_watchdog_integration_pipeline_is_part_of_the_tree(self, tmp_path):
        _write_pipeline(tmp_path, "repair", {"brain": _agent_node("fix")})
        _bind(tmp_path, "repair", "default", {"fix": "example-pack:fix"})
        _write_pipeline(tmp_path, "integrate", {"brain": _agent_node("merge")})
        _bind(tmp_path, "integrate", "default", {"merge": "mock:merge"})
        path = _write_pipeline(
            tmp_path,
            "top",
            {"step": {"type": "script", "script": "scripts/x.sh"}},
            watchdog={"pipeline": "repair", "integration": "integrate", "max_attempts": 1},
        )

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is True

    def test_a_called_pipeline_without_binding_files_contributes_nothing(self, tmp_path):
        _write_pipeline(tmp_path, "leaf", {"brain": _agent_node("analyse")})
        path = _write_pipeline(tmp_path, "top", {"sub": {"type": "pipeline", "pipeline": "leaf"}})

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is False

    def test_a_profile_the_pipeline_does_not_ship_is_left_to_startup(self, tmp_path):
        path = _write_pipeline(tmp_path, "top", {"brain": _agent_node("analyse")})
        _bind(tmp_path, "top", "default", {"analyse": "mock:analyse"})

        assert run_tree_reaches_mock_workflows(tmp_path, path, "missing") is False

    def test_a_cycle_between_pipelines_terminates(self, tmp_path):
        _write_pipeline(tmp_path, "a", {"sub": {"type": "pipeline", "pipeline": "b"}})
        _write_pipeline(tmp_path, "b", {"sub": {"type": "pipeline", "pipeline": "a"}})
        path = _write_pipeline(tmp_path, "top", {"sub": {"type": "pipeline", "pipeline": "a"}})

        assert run_tree_reaches_mock_workflows(tmp_path, path, "default") is False

    def test_a_pipeline_file_that_does_not_exist_reaches_nothing(self, tmp_path):
        assert (
            run_tree_reaches_mock_workflows(tmp_path, tmp_path / "absent.yaml", "default") is False
        )
