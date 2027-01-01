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

"""A generated pack is listed with its provenance, contains a failing generator, and refuses edits."""

# ruff: noqa: F811

import json
import shutil
from pathlib import Path

import pytest

from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _add_project,
    _connect,
    _send_recv,
    api,
    deployer,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
GENERATOR_FIXTURES = PLATFORM_PACKS / "reference" / "generator" / "fixtures"
GENERATED_NAME = "reference-generated"
DECLARED_INPUT = ".artalized/reference-generator/input.json"
DECLARED_RUNTIME = ".artalized/reference-generator/runtime/greet.sh"


@pytest.fixture(autouse=True)
def platform_packs(tmp_path, monkeypatch):
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


def seed_generating_workspace(root: Path) -> Path:
    """A workspace that declares the reference extension and holds its generator inputs."""
    workspace = root / "ws"
    (workspace / ".artalized/reference-generator/runtime").mkdir(parents=True)
    (workspace / DECLARED_INPUT).write_text((GENERATOR_FIXTURES / "input.json").read_text())
    shutil.copy(GENERATOR_FIXTURES / "greet.sh", workspace / DECLARED_RUNTIME)
    (workspace / ".artalized/dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
    return workspace


async def listed_packs(ws, workspace: Path) -> dict[str, dict]:
    reply = await _send_recv(ws, {"type": "list_installed_packs", "workspace": str(workspace)})
    assert reply["type"] == "installed_packs_list", reply
    return {entry["name"]: entry for entry in reply["packs"]}


async def test_the_generated_pack_is_listed_with_provenance_and_its_key(api, tmp_path):
    workspace = seed_generating_workspace(tmp_path)

    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
        packs = await listed_packs(ws, workspace)

    entry = packs[GENERATED_NAME]
    assert entry["provenance"] == "generated"
    assert entry["generated_by"] == "reference"
    assert entry["generation_error"] is None
    assert len(entry["generation_key"]) == 32
    assert entry["signature"] == {"status": "unsigned"}
    assert entry["pipelines_shipped"] == 1
    assert packs["reference"]["provenance"] == "first_party"
    assert "generated_by" not in packs["reference"]


OTHER_PIPELINE = (
    "pipeline:\n"
    "  id: ready-one\n"
    "  pack: artalized/other\n"
    "  description: A ready pipeline.\n"
    "  keywords: [ready]\n"
    "  nodes:\n"
    "    s:\n"
    "      type: script\n"
    "      script: echo hi\n"
)


async def test_a_broken_generator_is_reported_on_its_entry_only(api, deployer, tmp_path):
    workspace = seed_generating_workspace(tmp_path)
    (workspace / DECLARED_INPUT).write_text("{ not json")
    deployer.pack_pipelines["other"] = {"ready-one.yaml": OTHER_PIPELINE}

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["other"])
        packs = await listed_packs(ws, workspace)
        pipelines = await _send_recv(ws, {"type": "list_pipelines"})

    entry = packs[GENERATED_NAME]
    assert entry["provenance"] == "generated"
    assert entry["generation_key"] is None
    assert "reference" in entry["generation_error"]
    assert added["type"] == "project_added"
    assert any(error["pack"] == GENERATED_NAME for error in added["pipeline_errors"])
    assert packs["reference"]["provenance"] == "first_party"
    assert packs["other"]["pipelines_registered"] == 1
    assert pipelines["type"] == "pipelines_list"
    registered = {entry["pipeline_config"] for entry in pipelines["pipelines"]}
    assert not any(config.startswith(f"{GENERATED_NAME}:") for config in registered)
    assert any(config.startswith("other:") for config in registered)


async def test_the_editor_refuses_to_write_a_generated_pipeline(api, tmp_path):
    workspace = seed_generating_workspace(tmp_path)

    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
        by_address = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": f"{GENERATED_NAME}:pipelines/hello.yaml",
                "yaml": "pipeline:\n  id: hello\n  nodes: {}\n",
            },
        )
        packs = await listed_packs(ws, workspace)
        key = packs[GENERATED_NAME]["generation_key"]
        by_path = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": f".artalized/packs-generated/{GENERATED_NAME}/{key}/pipelines/hello.yaml",
                "yaml": "pipeline:\n  id: hello\n  nodes: {}\n",
            },
        )

    for refusal in (by_address, by_path):
        assert refusal["type"] == "pipeline.write_error", refusal
        assert refusal["code"] == "pack_is_generated"
        assert "reference" in refusal["message"]
        assert "generator inputs" in refusal["message"]
    stored = (
        workspace / ".artalized/packs-generated" / GENERATED_NAME / key / "pipelines/hello.yaml"
    )
    assert "Generated by the reference generator" in stored.read_text()


def test_a_repair_targeting_the_generated_store_is_refused_pointing_at_the_generator(tmp_path):
    from artalized_pipeline.generated_packs import generated_pack_store
    from artalized_server.repair_integration import generated_store_refusal

    workspace = seed_generating_workspace(tmp_path)
    target = generated_pack_store(workspace) / GENERATED_NAME / ("a" * 32) / "scripts" / "run.sh"
    inside = json.dumps({"verdict": "proven", "files": [str(target)]})
    outside = json.dumps({"verdict": "proven", "files": [str(workspace / "scripts" / "run.sh")]})

    refusal = generated_store_refusal(workspace, inside)

    assert refusal is not None
    assert "generated by extension 'reference'" in refusal
    assert "generator inputs" in refusal
    assert generated_store_refusal(workspace, outside) is None
    assert generated_store_refusal(workspace, "not json") is None
