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

"""REQ-FEATURE-004 AC-005/AC-007: the `example-single-shot` reference pipeline.

The pipeline ships in the reference pack with a `default` (claude) and a `mock`
binding. On the mock binding both single-shot nodes run on the scripted mock
backend: the run completes, the Messages API transport is never touched and no
`served_by` is recorded.
"""

import sqlite3

import anthropic
import httpx2 as httpx
import pytest
import yaml

from artalized_pipeline.assistant_backends import messages_api
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.engine import load_pipeline_config, validate_pipeline_startup
from artalized_pipeline.models import NodeType

from .conftest import REPO_ROOT

_PIPELINE_ID = "example-single-shot"
_PACK_DIRECTORY = REPO_ROOT / "packs" / "reference"


def _failing_client(requests: list[httpx.Request]):
    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        pytest.fail("the mock binding must never reach the Messages API")

    def build(api_key: str) -> anthropic.Anthropic:
        return anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        )

    return build


def test_shipped_files_declare_single_shot_agent_and_logic_nodes() -> None:
    config = load_pipeline_config(_PACK_DIRECTORY / "pipelines" / f"{_PIPELINE_ID}.yaml")

    single_shot_types = {node.type for node in config.nodes if node.single_shot}
    assert single_shot_types == {NodeType.AGENT, NodeType.AGENT_ROUTER}
    assert config.binding_profile == "mock"
    for profile, ai_tool in (("default", "claude"), ("mock", "artalized-mock-agent")):
        binding_path = _PACK_DIRECTORY / "bindings" / f"{_PIPELINE_ID}.{profile}.binding.yaml"
        assert yaml.safe_load(binding_path.read_text())["binding"]["ai_tool"] == ai_tool


def test_pipeline_passes_startup_validation(e2e_harness, monkeypatch) -> None:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    deploy_pack(REPO_ROOT, "reference", e2e_harness.workspace_root)
    path = (
        e2e_harness.workspace_root
        / ".artalized"
        / "packs-fetched"
        / "reference"
        / "pipelines"
        / f"{_PIPELINE_ID}.yaml"
    )

    config = validate_pipeline_startup(e2e_harness.workspace_root, path)

    assert config.id == _PIPELINE_ID


def test_mock_binding_runs_without_a_network_call(e2e_harness, monkeypatch) -> None:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "sk-ant-never-used")
    requests: list[httpx.Request] = []
    monkeypatch.setattr(messages_api, "build_client", _failing_client(requests))
    deploy_pack(REPO_ROOT, "reference", e2e_harness.workspace_root)
    path = (
        e2e_harness.workspace_root
        / ".artalized"
        / "packs-fetched"
        / "reference"
        / "pipelines"
        / f"{_PIPELINE_ID}.yaml"
    )

    result = e2e_harness.run(_PIPELINE_ID, path, binding_profile="mock")

    statuses = result.node_run_statuses()
    assert statuses["summarize"] == statuses["judge"] == "completed"
    assert statuses["approved"] == "completed"
    assert requests == []
    with sqlite3.connect(e2e_harness.db_path) as connection:
        served_by = [row[0] for row in connection.execute("SELECT served_by FROM node_runs")]
    assert served_by and all(value is None for value in served_by)
