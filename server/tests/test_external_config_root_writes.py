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

"""REQ-CLI-026 AC-001: write handlers resolve a logical `.artalized/` address under the config root.

A project registered with an external config root keeps its pipelines and bindings
there. The editor sends logical `.artalized/<path>` addresses, so the server maps
them to `config_root(workspace)`; nothing may be created under
`<workspace>/.artalized/`.
"""

from pathlib import Path

import pytest

from artalized_pipeline.config_root import bind_config_root, unbind_config_root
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
LOGICAL_PIPELINE = f".artalized/pipelines/{PIPELINE_ID}.yaml"
REFERENCE_PACK = _ARTALIZED_PROJECT_ROOT / "packs" / "reference"


@pytest.fixture
def external_project(tmp_path: Path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "elsewhere" / "cfg"
    root.mkdir(parents=True)
    bind_config_root(workspace, root)
    yield workspace, root
    unbind_config_root(workspace)


def _pipeline_yaml() -> str:
    return (REFERENCE_PACK / "pipelines" / f"{PIPELINE_ID}.yaml").read_text(encoding="utf-8")


async def _write(ws, workspace: Path, address: str) -> dict:
    return await _send_recv(
        ws,
        {
            "type": "pipeline.write",
            "workspace": str(workspace),
            "pipeline_config": address,
            "yaml": _pipeline_yaml(),
        },
    )


async def test_write_lands_under_the_external_config_root(
    api, external_project, real_platform_pack_source
):
    workspace, root = external_project
    async with await _connect(api) as ws:
        reply = await _write(ws, workspace, LOGICAL_PIPELINE)

    assert reply["type"] == "pipeline.write_ok", reply
    assert (root / "pipelines" / f"{PIPELINE_ID}.yaml").read_text() == _pipeline_yaml()
    assert not (workspace / ".artalized").exists()


async def test_read_validate_and_browse_resolve_the_same_logical_address(
    api, external_project, real_platform_pack_source, project_registry
):
    workspace, root = external_project
    project = project_registry.register(name="external", workspace_path=str(workspace))
    async with await _connect(api) as ws:
        await _write(ws, workspace, LOGICAL_PIPELINE)
        read = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": LOGICAL_PIPELINE,
            },
        )
        validated = await _send_recv(
            ws,
            {
                "type": "pipeline.validate",
                "workspace": str(workspace),
                "pipeline_config": LOGICAL_PIPELINE,
                "yaml": _pipeline_yaml(),
            },
        )
        browsed = await _send_recv(
            ws,
            {
                "type": "workspace.browse",
                "project_id": project.id,
                "path": ".artalized/pipelines",
            },
        )

    assert read["type"] == "pipeline.read_ok", read
    assert read["yaml"] == _pipeline_yaml()
    assert validated["type"] == "pipeline.validate_ok", validated
    assert browsed["type"] == "workspace.browse", browsed
    assert browsed["path"] == ".artalized/pipelines"
    assert {"name": f"{PIPELINE_ID}.yaml", "kind": "file"} in browsed["entries"]
    assert (root / "pipelines").is_dir()
    assert not (workspace / ".artalized").exists()


async def test_bindings_copy_and_its_targets_use_the_external_config_root(
    api, external_project, real_platform_pack_source
):
    workspace, root = external_project
    async with await _connect(api) as ws:
        targets = await _send_recv(
            ws,
            {
                "type": "pipeline.bindings.copy_targets",
                "workspace": str(workspace),
                "pipeline_config": PACK_ADDRESS,
            },
        )
        copied = await _send_recv(
            ws,
            {
                "type": "pipeline.bindings.copy",
                "workspace": str(workspace),
                "pipeline_config": PACK_ADDRESS,
            },
        )

    assert targets["type"] == "pipeline.bindings.copy_targets", targets
    assert targets["targets"], targets
    assert copied["type"] == "pipeline.bindings.copy_ok", copied
    written = sorted(path.name for path in (root / "bindings").iterdir())
    assert written
    assert all(name.startswith(f"{PIPELINE_ID}.") for name in written)
    assert not (workspace / ".artalized").exists()


async def test_default_root_project_still_writes_in_the_workspace(
    api, tmp_path, real_platform_pack_source
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        reply = await _write(ws, workspace, LOGICAL_PIPELINE)

    assert reply["type"] == "pipeline.write_ok", reply
    assert (workspace / ".artalized" / "pipelines" / f"{PIPELINE_ID}.yaml").is_file()


@pytest.mark.parametrize(
    "escaping_address",
    [
        ".artalized/../escape.yaml",
        ".artalized/pipelines/../../../escape.yaml",
    ],
)
async def test_traversal_out_of_the_external_root_is_refused(
    api, external_project, real_platform_pack_source, escaping_address
):
    workspace, root = external_project
    async with await _connect(api) as ws:
        reply = await _write(ws, workspace, escaping_address)

    assert reply["type"] == "error", reply
    assert reply["code"] == "path_outside_workspace"
    assert not (root.parent / "escape.yaml").exists()
    assert not (workspace / ".artalized").exists()


async def test_symlink_out_of_the_external_root_is_refused(
    api, external_project, real_platform_pack_source, tmp_path
):
    workspace, root = external_project
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "pipelines").symlink_to(outside, target_is_directory=True)
    async with await _connect(api) as ws:
        reply = await _write(ws, workspace, LOGICAL_PIPELINE)

    assert reply["code"] == "path_outside_workspace", reply
    assert list(outside.iterdir()) == []
