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

"""The replay reference pipeline and the replay demo pipeline (REQ-PIPELINE-108 AC-005).

`example-replay` (reference pack) isolates the `side_effects` construct with two replayable
nodes; `replay-target` (demo) adds the `workspace` and `external` declarations the reference
pipeline leaves out. Both are loaded from the workspace `full_demo_workspace` deploys the way
`demo/setup.sh` does, so these checks cover what the demo actually runs.
"""

from pathlib import Path

from artalized_pipeline.engine import load_pipeline_config, validate_pipeline_startup
from artalized_pipeline.models import NodeType, SideEffects
from artalized_pipeline.stub_run import run_stubbed

from .test_stub_run_shipped_pipelines import _pipeline_path

_REFERENCE_PACK = "reference"
_REFERENCE_PIPELINE = "example-replay"
_DEMO_PIPELINE = "replay-target"


def _reference_pipeline_path(workspace: Path) -> Path:
    return _pipeline_path(workspace, _REFERENCE_PACK, _REFERENCE_PIPELINE)


def _demo_pipeline_path(workspace: Path) -> Path:
    return workspace / ".artalized" / "pipelines" / f"{_DEMO_PIPELINE}.yaml"


def _side_effects_by_node(path: Path) -> dict[str, SideEffects]:
    config = load_pipeline_config(path)
    return {node.id: node.side_effects for node in config.nodes}


def test_reference_pipeline_declares_replayable_nodes(full_demo_workspace: Path) -> None:
    path = _reference_pipeline_path(full_demo_workspace)

    config = load_pipeline_config(path)
    draft = next(node for node in config.nodes if node.id == "draft")
    tally = next(node for node in config.nodes if node.id == "tally")

    assert draft.type == NodeType.AGENT
    assert tally.type == NodeType.SCRIPT
    assert draft.side_effects == SideEffects.NONE
    assert tally.side_effects == SideEffects.NONE
    assert draft.side_effects_declared and tally.side_effects_declared
    assert draft.prompt, "the prompt patch the demo applies needs an inline prompt to replace"


def test_demo_pipeline_declares_a_workspace_and_an_external_node(full_demo_workspace: Path) -> None:
    effects = _side_effects_by_node(_demo_pipeline_path(full_demo_workspace))

    assert effects["prepare"] == SideEffects.WORKSPACE
    assert effects["publish"] == SideEffects.EXTERNAL


def test_both_pipelines_pass_startup_validation(full_demo_workspace: Path) -> None:
    for path in (
        _reference_pipeline_path(full_demo_workspace),
        _demo_pipeline_path(full_demo_workspace),
    ):
        config = validate_pipeline_startup(full_demo_workspace, path)

        assert config.id in (_REFERENCE_PIPELINE, _DEMO_PIPELINE)


def test_stub_run_of_the_reference_pipeline_completes(full_demo_workspace: Path) -> None:
    report = run_stubbed(full_demo_workspace, _reference_pipeline_path(full_demo_workspace))

    assert report.ok
    assert report.covered_path_count >= 1
