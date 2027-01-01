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

"""REQ-PIPELINE-131 AC-001: a batch node is routed to the Message Batches backend."""

from typing import Any

import pytest

from artalized_pipeline import engine
from artalized_pipeline.assistant_backends import (
    MessagesBatchBackend,
    messages_api,
    resolve_backend_for_execution,
)
from artalized_pipeline.engine_config import EngineConfig
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.node_support import NodeExecutionError
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.single_shot_routing import resolve_single_shot_route


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ARTALIZED_MESSAGES_API_KEY", raising=False)


def _node(**overrides: Any) -> PipelineNode:
    fields: dict[str, Any] = {
        "id": "classify",
        "type": NodeType.AGENT,
        "prompt": "Classify.",
        "model": "haiku",
        "single_shot": True,
        "batch": True,
        "output_schema": {"label": OutputField(type="string", required=True)},
    }
    fields.update(overrides)
    return PipelineNode(**fields)


def _config(node: PipelineNode, ai_tool: str = "claude") -> PipelineConfig:
    return PipelineConfig(id="pipe", ai_tool=ai_tool, nodes=[node])


def test_a_batch_node_with_a_credential_routes_to_the_messages_batch_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
    node = _node()
    route = resolve_single_shot_route(node, _config(node))
    assert isinstance(route.backend, MessagesBatchBackend)
    assert route.served_by == "messages_batch"
    assert route.on_messages_batch is True
    assert route.on_messages_api is False


def test_a_batch_node_without_a_credential_is_refused_never_run_live() -> None:
    node = _node()
    with pytest.raises(NodeExecutionError, match="classify"):
        resolve_single_shot_route(node, _config(node))


def test_a_batch_route_gets_no_live_output_retry() -> None:
    node = _node(output_retry_budget=3)
    route = resolve_single_shot_route(node, _config(node), api_key="key")
    assert engine._resolve_output_retry_budget(node, EngineConfig(), route) == 0


def test_the_mock_binding_keeps_the_mock_backend_with_no_network_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")

    def forbidden(api_key: str) -> None:
        raise AssertionError("the mock binding must make no network call")

    monkeypatch.setattr(messages_api, "build_client", forbidden)
    node = _node()
    route = resolve_single_shot_route(node, _config(node, "artalized-mock-agent"))
    assert route.backend is resolve_backend_for_execution("artalized-mock-agent")
    assert route.served_by is None


def test_a_single_shot_node_that_is_not_batch_still_routes_to_the_messages_api(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
    node = _node(batch=False)
    route = resolve_single_shot_route(node, _config(node))
    assert route.served_by == "messages_api"
