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


# ruff: noqa: F811

"""REQ-UI-107 AC-2: a pack pipeline copied through the server's own messages is
accepted by the engine's startup gate under its declared profile.

The seam under test is WebSocket server -> engine: the copy is made with the real
`pipeline.read` / `pipeline.bindings.copy` / `pipeline.write` handlers, and the
copied file is then validated by the engine's real `validate_pipeline_startup`.
The agent itself is not launched here; the live-stack leg is TC-002's
cross-hybrid check.
"""

import pytest
import yaml

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _ARTALIZED_PROJECT_ROOT,
    _connect,
    _send_recv,
    api,
    deployer,
    project_registry,
    real_platform_pack_source,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)

PIPELINE_ID = "example-inline-prompt"
PACK_ADDRESS = f"reference:pipelines/{PIPELINE_ID}.yaml"
COPY_TARGET = f".artalized/pipelines/{PIPELINE_ID}.yaml"
REFERENCE_PACK = _ARTALIZED_PROJECT_ROOT / "packs" / "reference"


async def _copy_pipeline(ws, workspace, *, with_bindings: bool) -> None:
    read = await _send_recv(
        ws,
        {"type": "pipeline.read", "workspace": str(workspace), "pipeline_config": PACK_ADDRESS},
    )
    assert read["type"] == "pipeline.read_ok", read
    if with_bindings:
        copied = await _send_recv(
            ws,
            {
                "type": "pipeline.bindings.copy",
                "workspace": str(workspace),
                "pipeline_config": PACK_ADDRESS,
            },
        )
        assert copied["type"] == "pipeline.bindings.copy_ok", copied
    written = await _send_recv(
        ws,
        {
            "type": "pipeline.write",
            "workspace": str(workspace),
            "pipeline_config": COPY_TARGET,
            "yaml": read["yaml"],
        },
    )
    assert written["type"] == "pipeline.write_ok", written


async def test_copied_pipeline_with_bindings_passes_the_engine_startup_gate(
    api, tmp_path, real_platform_pack_source
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        await _copy_pipeline(ws, workspace, with_bindings=True)

    config = validate_pipeline_startup(workspace, workspace / COPY_TARGET, binding_profile="mock")

    assert config.ai_tool == "artalized-mock-agent"
    original = yaml.safe_load((REFERENCE_PACK / "pipelines" / f"{PIPELINE_ID}.yaml").read_text())
    copied = yaml.safe_load((workspace / COPY_TARGET).read_text())
    assert list(copied["pipeline"]["nodes"]) == list(original["pipeline"]["nodes"])


async def test_copy_without_bindings_is_refused_at_startup_as_missing_binding(
    api, tmp_path, real_platform_pack_source
):
    """The reported bug: without the bindings copy, the refusal names the binding."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        await _copy_pipeline(ws, workspace, with_bindings=False)

    with pytest.raises(PipelineStartupError) as excinfo:
        validate_pipeline_startup(workspace, workspace / COPY_TARGET, binding_profile="mock")

    message = str(excinfo.value)
    assert f"Binding file missing for pipeline '{PIPELINE_ID}' profile 'mock'" in message
    for leaked in ("bwrap", "execvp", "sandbox"):
        assert leaked not in message
