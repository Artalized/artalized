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

"""REQ-PIPELINE-093 AC-004: a resolved ``ai_tool`` must name a registered backend."""

from pathlib import Path

import pytest

from artalized_pipeline.assistant_backends import (
    ClaudeCompatibleCliBackend,
    registered_backend,
    registered_backend_names,
)
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from tests.test_implicit_binding_resolution import (
    PACK,
    _write_binding,
    _write_model_mapping,
    _write_pack_manifest,
    _write_pack_pipeline,
)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    _write_model_mapping(tmp_path)
    _write_pack_manifest(tmp_path)
    return tmp_path


def _start_with_binding_tool(workspace: Path, ai_tool: str):
    # Declared ambient so the check under test is the registry's, not the
    # REQ-PIPELINE-117 refusal of an undeclared pipeline on a tool that cannot isolate.
    path = _write_pack_pipeline(
        workspace,
        "wrapper",
        ["analyse"],
        agent_environment="ambient",
        agent_environment_reason="Exercises the backend registry, not isolation.",
    )
    _write_binding(
        workspace, "wrapper", "default", resolve={"analyse": f"{PACK}:analyse"}, ai_tool=ai_tool
    )
    return validate_pipeline_startup(workspace, path)


def test_binding_file_with_unregistered_ai_tool_is_refused(workspace: Path):
    with pytest.raises(PipelineStartupError) as raised:
        _start_with_binding_tool(workspace, "not-a-backend")

    message = str(raised.value)
    assert "'not-a-backend'" in message
    assert "binding file" in message
    for name in registered_backend_names():
        assert name in message


def test_manifest_ai_tool_unregistered_is_refused_naming_the_pack_manifest(tmp_path: Path):
    _write_model_mapping(tmp_path)
    _write_pack_manifest(tmp_path, ai_tool="not-a-backend")
    path = _write_pack_pipeline(tmp_path, "wrapper", ["analyse"])

    with pytest.raises(PipelineStartupError) as raised:
        validate_pipeline_startup(tmp_path, path)

    assert "pack manifest" in str(raised.value)
    assert "'not-a-backend'" in str(raised.value)


@pytest.mark.parametrize("name", ["claude", "noop", "scripted", "artalized-mock-agent"])
def test_builtin_backends_pass(workspace: Path, name: str):
    # The mock agent additionally demands 'mock:' contract references, a
    # different check; only the registry refusal is under test here.
    try:
        config = _start_with_binding_tool(workspace, name)
    except PipelineStartupError as exc:
        assert "no registered assistant backend" not in str(exc)
    else:
        assert config.ai_tool == name


def test_test_registered_backend_passes(workspace: Path):
    with registered_backend(ClaudeCompatibleCliBackend(executable="custom-cli")):
        assert _start_with_binding_tool(workspace, "custom-cli").ai_tool == "custom-cli"


def test_refusal_happens_before_any_node_runs(workspace: Path):
    # validate_pipeline_startup raises before run_pipeline can create a node run,
    # and run_pipeline calls it first, so no execution state can exist.
    with pytest.raises(PipelineStartupError):
        _start_with_binding_tool(workspace, "not-a-backend")
    assert not (workspace / ".artalized" / "state.db").exists()
