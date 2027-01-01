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

"""REQ-FEATURE-004 AC-002/AC-003/AC-005: per-node routing, the served_by record, the notice."""

import json
from pathlib import Path
from typing import Any

import anthropic
import httpx2 as httpx
import pytest

from artalized_pipeline import engine, runner, single_shot_routing
from artalized_pipeline.assistant_backends import (
    ClaudeCodeBackend,
    ClaudeCompatibleCliBackend,
    MessagesApiBackend,
    messages_api,
    resolve_backend_for_execution,
)
from artalized_pipeline.engine_config import EngineConfig
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.single_shot_routing import resolve_single_shot_route
from artalized_pipeline.state import SQLiteStateStore

_MAPPING = {"haiku": "claude-haiku-5-5"}


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ARTALIZED_MESSAGES_API_KEY", raising=False)


def _node(**overrides: Any) -> PipelineNode:
    fields: dict[str, Any] = {
        "id": "translate",
        "type": NodeType.AGENT,
        "prompt": "Translate.",
        "model": "haiku",
        "single_shot": True,
        "output_schema": {"translation": OutputField(type="string", required=True)},
    }
    fields.update(overrides)
    return PipelineNode(**fields)


def _config(node: PipelineNode, ai_tool: str = "claude") -> PipelineConfig:
    return PipelineConfig(id="pipe", ai_tool=ai_tool, nodes=[node])


def _stub_api(monkeypatch: pytest.MonkeyPatch, text: str) -> list[httpx.Request]:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        body = {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "model": "claude-haiku-5-5",
            "content": [{"type": "text", "text": text}],
            "stop_reason": "end_turn",
            "stop_sequence": None,
            "usage": {"input_tokens": 4, "output_tokens": 2},
        }
        return httpx.Response(200, json=body)

    monkeypatch.setattr(
        messages_api,
        "build_client",
        lambda api_key: anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        ),
    )
    return requests


def _node_run(tmp_path: Path) -> tuple[Path, str, str]:
    store = IdentityStore(tmp_path / "state.db")
    branch = store.create_branch("pipe", "main")
    run = store.create_run("pipe", branch["id"], "api", dag_snapshot_id="snap-1")
    node_run = store.create_node_run(run["id"], node_id="translate")
    return tmp_path / "state.db", run["id"], node_run["id"]


class TestRouting:
    def test_a_node_that_is_not_single_shot_stays_on_the_pipeline_backend(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
        node = _node(single_shot=False)
        route = resolve_single_shot_route(node, _config(node))
        backend, served_by = route.backend, route.served_by
        assert isinstance(backend, ClaudeCodeBackend)
        assert served_by is None

    def test_single_shot_with_a_credential_routes_to_the_messages_api(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
        node = _node()
        route = resolve_single_shot_route(node, _config(node))
        backend, served_by = route.backend, route.served_by
        assert isinstance(backend, MessagesApiBackend)
        assert served_by == "messages_api"

    def test_the_environment_is_read_once_per_route(self, monkeypatch: pytest.MonkeyPatch) -> None:
        reads: list[int] = []

        def read_key() -> str:
            reads.append(1)
            return "key"

        monkeypatch.setattr(single_shot_routing, "resolve_messages_api_key", read_key)
        node = _node()
        route = resolve_single_shot_route(node, _config(node))
        assert route.on_messages_api is True
        assert len(reads) == 1

    def test_the_retry_budget_follows_the_route_it_is_given(self) -> None:
        node = _node(output_retry_budget=3)
        served = single_shot_routing.SingleShotRoute(backend=None, served_by="messages_api")  # type: ignore[arg-type]
        fallback = single_shot_routing.SingleShotRoute(
            backend=None,  # type: ignore[arg-type]
            served_by="claude_code_fallback",
        )
        config = EngineConfig()
        assert engine._resolve_output_retry_budget(node, config, served) == 0
        assert engine._resolve_output_retry_budget(node, config, fallback) == 3

    def test_only_the_claude_code_backend_advertises_the_reroute_capability(self) -> None:
        assert ClaudeCodeBackend.capabilities.single_shot_reroute is True
        assert ClaudeCompatibleCliBackend.capabilities.single_shot_reroute is False
        assert (
            resolve_backend_for_execution("artalized-mock-agent").capabilities.single_shot_reroute
            is False
        )

    def test_the_shared_anthropic_key_also_enables_the_route(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ANTHROPIC_API_KEY", "key")
        node = _node()
        served_by = resolve_single_shot_route(node, _config(node)).served_by
        assert served_by == "messages_api"

    def test_single_shot_without_a_credential_falls_back_to_claude_code(self) -> None:
        node = _node()
        route = resolve_single_shot_route(node, _config(node))
        backend, served_by = route.backend, route.served_by
        assert isinstance(backend, ClaudeCodeBackend)
        assert served_by == "claude_code_fallback"

    def test_a_claude_compatible_cli_is_never_routed_but_records_the_fallback_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
        node = _node()
        compatible = ClaudeCompatibleCliBackend.__new__(ClaudeCompatibleCliBackend)
        monkeypatch.setattr(
            single_shot_routing, "resolve_backend_for_execution", lambda name: compatible
        )
        route = resolve_single_shot_route(node, _config(node, "other-cli"))
        backend, served_by = route.backend, route.served_by
        assert backend is compatible
        assert served_by == "claude_code_fallback"

    def test_the_mock_binding_runs_on_the_mock_backend_with_no_network_call(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")

        def forbidden(api_key: str) -> None:
            raise AssertionError("the mock binding must make no network call")

        monkeypatch.setattr(messages_api, "build_client", forbidden)
        node = _node()
        config = _config(node, "artalized-mock-agent")
        route = resolve_single_shot_route(node, config)
        backend, served_by = route.backend, route.served_by
        assert backend is resolve_backend_for_execution("artalized-mock-agent")
        assert served_by is None


class TestAgentExecution:
    def _forbid_claude_code(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def forbidden(self: Any, inv: Any) -> Any:
            raise AssertionError("no Claude Code session may start")

        monkeypatch.setattr(ClaudeCodeBackend, "run_agent_node", forbidden)

    def test_messages_api_serves_the_node_and_the_record_says_so(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
        requests = _stub_api(monkeypatch, '{"translation": "bonjour"}')
        self._forbid_claude_code(monkeypatch)
        db_path, run_id, node_run_id = _node_run(tmp_path)
        node = _node()

        output, _ = runner.execute_agent_node(
            node,
            _config(node),
            tmp_path,
            _MAPPING,
            "pipe",
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=db_path,
        )

        assert output == '{"translation": "bonjour"}'
        assert len(requests) == 1
        assert json.loads(requests[0].content)["model"] == "claude-haiku-5-5"
        store = IdentityStore(db_path)
        assert store.get_node_run(node_run_id)["served_by"] == "messages_api"
        chunks = store.list_output_chunks(node_run_id)
        assert all(chunk["stream"] != "stderr" for chunk in chunks)
        state = SQLiteStateStore(db_path)
        assert state.get_variable(run_id, "nodes.translate.output", "translation") == "bonjour"

    def test_the_fallback_runs_claude_code_records_it_and_names_the_node(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        requests = _stub_api(monkeypatch, "unused")
        invocations: list[Any] = []

        def fake_claude(self: Any, inv: Any) -> tuple[str, str | None]:
            invocations.append(inv)
            return "claude answer", "session-1"

        monkeypatch.setattr(ClaudeCodeBackend, "run_agent_node", fake_claude)
        db_path, run_id, node_run_id = _node_run(tmp_path)
        node = _node()

        output, session_id = runner.execute_agent_node(
            node,
            _config(node),
            tmp_path,
            _MAPPING,
            "pipe",
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=db_path,
        )

        assert (output, session_id) == ("claude answer", "session-1")
        assert requests == []
        assert len(invocations) == 1
        store = IdentityStore(db_path)
        assert store.get_node_run(node_run_id)["served_by"] == "claude_code_fallback"
        notices = [c for c in store.list_output_chunks(node_run_id) if c["stream"] == "stderr"]
        assert len(notices) == 1
        assert "translate" in notices[0]["content"]
        assert "no Messages API credential" in notices[0]["content"]

    def test_a_node_that_is_not_single_shot_records_no_serving_path(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        monkeypatch.setattr(
            ClaudeCodeBackend, "run_agent_node", lambda self, inv: ("claude answer", None)
        )
        db_path, run_id, node_run_id = _node_run(tmp_path)
        node = _node(single_shot=False)
        runner.execute_agent_node(
            node,
            _config(node),
            tmp_path,
            _MAPPING,
            "pipe",
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=db_path,
        )
        store = IdentityStore(db_path)
        assert store.get_node_run(node_run_id)["served_by"] is None
        assert store.list_output_chunks(node_run_id) == []


class TestLogicExecution:
    def test_logic_node_is_served_by_the_messages_api_and_records_it(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
        requests = _stub_api(monkeypatch, "approved")
        db_path, run_id, node_run_id = _node_run(tmp_path)
        node = PipelineNode(
            id="pick",
            type=NodeType.AGENT_ROUTER,
            additional_context="Acceptable?",
            model="haiku",
            single_shot=True,
        )
        branch = runner.execute_agent_router_node(
            node,
            _config(node),
            tmp_path,
            _MAPPING,
            "pipe",
            ["approved", "rejected"],
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=db_path,
            resolved_inputs={"draft": "bonjour"},
        )
        assert branch == "approved"
        assert "draft: bonjour" in json.loads(requests[0].content)["messages"][0]["content"]
        assert IdentityStore(db_path).get_node_run(node_run_id)["served_by"] == "messages_api"

    def test_logic_fallback_is_recorded_with_a_notice(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        monkeypatch.setattr(
            ClaudeCodeBackend, "run_agent_router_node", lambda self, inv: "rejected"
        )
        db_path, run_id, node_run_id = _node_run(tmp_path)
        node = PipelineNode(
            id="pick",
            type=NodeType.AGENT_ROUTER,
            additional_context="Acceptable?",
            single_shot=True,
        )
        branch = runner.execute_agent_router_node(
            node,
            _config(node),
            tmp_path,
            _MAPPING,
            "pipe",
            ["approved", "rejected"],
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=db_path,
        )
        assert branch == "rejected"
        store = IdentityStore(db_path)
        assert store.get_node_run(node_run_id)["served_by"] == "claude_code_fallback"
        notices = [c for c in store.list_output_chunks(node_run_id) if c["stream"] == "stderr"]
        assert "pick" in notices[0]["content"]


class TestRetryBudget:
    def test_a_node_served_by_the_messages_api_is_never_re_prompted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
        node = _node()
        budget = engine._resolve_output_retry_budget(
            node, EngineConfig(), resolve_single_shot_route(node, _config(node))
        )
        assert budget == 0

    def test_the_fallback_keeps_the_engine_default_budget(self) -> None:
        node = _node()
        engine_config = EngineConfig()
        budget = engine._resolve_output_retry_budget(
            node, engine_config, resolve_single_shot_route(node, _config(node))
        )
        assert budget == engine_config.agent_output_retry_budget

    def test_a_node_that_is_not_single_shot_keeps_the_engine_default_budget(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")
        node = _node(single_shot=False)
        engine_config = EngineConfig()
        budget = engine._resolve_output_retry_budget(
            node, engine_config, resolve_single_shot_route(node, _config(node))
        )
        assert budget == engine_config.agent_output_retry_budget


class TestCredentialPolicy:
    """AC-004 step 4: no Claude Code node environment, confined or not, carries the key."""

    @pytest.mark.parametrize("node_id", ["agent-node", "logic-node", "swc-node"])
    def test_credential_is_absent_from_every_agent_extension_environment(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, node_id: str
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "sk-ant-secret")
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "fake-subscription-token")
        policy = runner._agent_extension_policy(
            workspace_root=tmp_path,
            exec_cwd=tmp_path,
            ai_tool="claude",
            pipeline_id="pipe",
            node_capabilities=None,
            node_id=node_id,
            run_id="run",
        )
        for environment in (policy.env, policy.unconfined_env(), policy.sandbox_env()):
            assert "ARTALIZED_MESSAGES_API_KEY" not in environment
            assert "sk-ant-secret" not in environment.values()


class TestFallbackCaching:
    """AC-003 step 5: a declared node that falls back keeps the REQ-PIPELINE-091 behavior."""

    def test_a_qualifying_declared_node_is_in_the_inferred_set(self, tmp_path: Path) -> None:
        declared = _node(
            output_schema={},
            input_map={"text": "${nodes.begin.output}"},
        )
        undeclared = _node(
            id="plain",
            single_shot=False,
            output_schema={},
            input_map={"text": "${nodes.begin.output}"},
        )
        config = PipelineConfig(id="pipe", ai_tool="claude", nodes=[declared, undeclared], tools=())
        inferred = engine.classify_single_shot_agent_ids(
            config, {node.id: node for node in config.nodes}, tmp_path
        )
        assert "translate" in inferred
        assert "plain" not in inferred


class TestReattempts:
    def test_a_retried_fallback_node_announces_itself_once(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        monkeypatch.setattr(
            ClaudeCodeBackend, "run_agent_node", lambda self, inv: ("claude answer", None)
        )
        db_path, run_id, node_run_id = _node_run(tmp_path)
        node = _node()
        route = resolve_single_shot_route(node, _config(node))
        for invocation_kind in (None, "output_schema_retry", "watchdog_recovery"):
            runner.execute_agent_node(
                node,
                _config(node),
                tmp_path,
                _MAPPING,
                "pipe",
                node_run_id=node_run_id,
                run_id=run_id,
                db_path=db_path,
                invocation_kind=invocation_kind or "agent_node",
                single_shot_route=route,
            )
        store = IdentityStore(db_path)
        notices = [c for c in store.list_output_chunks(node_run_id) if c["stream"] == "stderr"]
        assert len(notices) == 1
        assert store.get_node_run(node_run_id)["served_by"] == "claude_code_fallback"


class TestFallbackLogicInputs:
    def test_the_fallback_logic_prompt_carries_the_resolved_inputs(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        prompts: list[str] = []

        class _Stop(Exception):
            pass

        def capture(self: Any, **kwargs: Any) -> Any:
            prompts.append(kwargs["prompt"])
            raise _Stop

        monkeypatch.setattr(ClaudeCodeBackend, "build_agent_router_command", capture)
        node = PipelineNode(
            id="pick",
            type=NodeType.AGENT_ROUTER,
            additional_context="Acceptable?",
            single_shot=True,
        )
        with pytest.raises(_Stop):
            runner.execute_agent_router_node(
                node,
                _config(node),
                tmp_path,
                _MAPPING,
                "pipe",
                ["approved", "rejected"],
                resolved_inputs={"draft": "bonjour"},
            )
        assert "draft: bonjour" in prompts[0]


class TestOptionalSdk:
    def test_the_backends_package_imports_without_the_anthropic_sdk(self) -> None:
        import subprocess
        import sys

        code = (
            "import sys; sys.modules['anthropic'] = None; "
            "import artalized_pipeline.assistant_backends as backends; "
            "assert backends.MessagesApiBackend"
        )
        completed = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
        assert completed.returncode == 0, completed.stderr
