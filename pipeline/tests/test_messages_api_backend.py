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

"""REQ-FEATURE-004 AC-002 / AC-004: the Messages API backend and its credential.

The API is stubbed at the HTTP seam: ``messages_api.build_client`` is replaced by
a factory returning an ``anthropic.Anthropic`` over an ``httpx.MockTransport``.
"""

import json
from collections.abc import Callable
from typing import Any

import anthropic
import httpx2 as httpx
import pytest

from artalized_pipeline import sandbox
from artalized_pipeline.assistant_backends import (
    InProcessBackend,
    MessagesApiBackend,
    TurnRequest,
    claude_code,
    get_backend,
    messages_api,
    resolve_messages_api_key,
)
from artalized_pipeline.runner import NodeExecutionError, NodeUsage

_SECRET = "sk-ant-test-secret-value"


class _Sink:
    def __init__(self) -> None:
        self.chunks: list[tuple[str, str]] = []
        self.usages: list[NodeUsage] = []

    def emit_chunk(self, kind: str, text: str) -> None:
        self.chunks.append((kind, text))

    def record_usage(self, usage: Any) -> None:
        self.usages.append(usage)


def _response(text: str = "hello", model: str = "claude-haiku-5-5") -> dict:
    return {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": [{"type": "text", "text": text}],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {
            "input_tokens": 11,
            "output_tokens": 7,
            "cache_creation_input_tokens": 3,
            "cache_read_input_tokens": 5,
        },
    }


def _install_stub(
    monkeypatch: pytest.MonkeyPatch, handler: Callable[[httpx.Request], httpx.Response]
) -> list[httpx.Request]:
    requests: list[httpx.Request] = []

    def recording_handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    def build_client(api_key: str) -> anthropic.Anthropic:
        return anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(recording_handler)),
        )

    monkeypatch.setattr(messages_api, "build_client", build_client)
    return requests


def _turn_request(prompt: str = "translate this", model_id: str | None = "claude-haiku-5-5"):
    return TurnRequest(
        prompt=prompt,
        model_id=model_id,
        predecessor_session_id=None,
        context="fresh",
        node_id="translate",
        interactive=False,
    )


@pytest.fixture(autouse=True)
def _api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", _SECRET)


class TestRequestShape:
    """AC-002 steps 1 and 3: one user message, the resolved model, no tools."""

    def test_sends_one_user_message_with_the_resolved_model(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        requests = _install_stub(
            monkeypatch, lambda request: httpx.Response(200, json=_response("answer"))
        )
        sink = _Sink()
        result = MessagesApiBackend(_SECRET).run_turn(_turn_request("translate this"), sink)

        assert len(requests) == 1
        assert requests[0].method == "POST"
        assert requests[0].url.path == "/v1/messages"
        body = json.loads(requests[0].content)
        assert body["model"] == "claude-haiku-5-5"
        assert body["messages"] == [{"role": "user", "content": "translate this"}]
        assert "tools" not in body
        assert "thinking" not in body
        assert body["max_tokens"] == messages_api.DEFAULT_MAX_TOKENS
        assert result.output == "answer"
        assert result.session_id is None

    def test_emits_the_answer_as_one_stdout_chunk(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _install_stub(monkeypatch, lambda request: httpx.Response(200, json=_response("answer")))
        sink = _Sink()
        MessagesApiBackend(_SECRET).run_turn(_turn_request(), sink)
        assert sink.chunks == [("stdout", "answer")]

    def test_concatenates_text_blocks_and_ignores_others(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload = _response()
        payload["content"] = [
            {"type": "text", "text": "one "},
            {"type": "text", "text": "two"},
        ]
        _install_stub(monkeypatch, lambda request: httpx.Response(200, json=payload))
        result = MessagesApiBackend(_SECRET).run_turn(_turn_request(), _Sink())
        assert result.output == "one two"

    def test_a_missing_model_id_is_a_node_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        requests = _install_stub(monkeypatch, lambda request: httpx.Response(200, json=_response()))
        with pytest.raises(NodeExecutionError, match="translate"):
            MessagesApiBackend(_SECRET).run_turn(_turn_request(model_id=None), _Sink())
        assert requests == []

    def test_the_backend_is_in_process_and_not_registered(self) -> None:
        backend = MessagesApiBackend(_SECRET)
        assert isinstance(backend, InProcessBackend)
        assert backend.capabilities.execution == "in_process"
        with pytest.raises(Exception):
            get_backend(backend.name)


class TestUsageMapping:
    """AC-002 step 7: the response usage is recorded through the sink."""

    def test_usage_maps_every_token_figure_and_the_served_model(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_stub(
            monkeypatch,
            lambda request: httpx.Response(200, json=_response(model="claude-haiku-5-5-served")),
        )
        sink = _Sink()
        MessagesApiBackend(_SECRET).run_turn(_turn_request(), sink)
        assert len(sink.usages) == 1
        usage = sink.usages[0]
        assert usage.input_tokens == 11
        assert usage.output_tokens == 7
        assert usage.cache_creation_tokens == 3
        assert usage.cache_read_tokens == 5
        assert usage.served_model == "claude-haiku-5-5-served"


class TestSdkErrors:
    """AC-002 step 8: SDK errors fail the node with the SDK message, never the key."""

    @pytest.mark.parametrize("status", [401, 429, 500])
    def test_http_errors_fail_the_node_without_the_key(
        self, monkeypatch: pytest.MonkeyPatch, status: int
    ) -> None:
        error = {"type": "error", "error": {"type": "api_error", "message": "upstream said no"}}
        _install_stub(monkeypatch, lambda request: httpx.Response(status, json=error))
        sink = _Sink()
        with pytest.raises(NodeExecutionError) as exc:
            MessagesApiBackend(_SECRET).run_turn(_turn_request(), sink)
        assert "upstream said no" in str(exc.value)
        assert "translate" in str(exc.value)
        assert _SECRET not in str(exc.value)
        assert sink.usages == []
        assert all(_SECRET not in text for _, text in sink.chunks)

    def test_a_network_failure_fails_the_node(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def refuse(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        _install_stub(monkeypatch, refuse)
        with pytest.raises(NodeExecutionError, match="translate"):
            MessagesApiBackend(_SECRET).run_turn(_turn_request(), _Sink())

    def test_the_backend_is_never_built_without_a_key(self) -> None:
        with pytest.raises(ValueError, match="API key"):
            MessagesApiBackend("")

    def test_the_backend_uses_the_key_it_was_given_not_the_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "from-the-environment")
        requests = _install_stub(monkeypatch, lambda request: httpx.Response(200, json=_response()))
        MessagesApiBackend(_SECRET).run_turn(_turn_request(), _Sink())
        assert any(_SECRET in value for value in requests[0].headers.values())
        assert not any("from-the-environment" in value for value in requests[0].headers.values())


class TestCredentialResolution:
    """AC-004: the key comes from the server environment, in a fixed order."""

    def test_credential_prefers_the_dedicated_variable(self) -> None:
        environ = {"ARTALIZED_MESSAGES_API_KEY": "dedicated", "ANTHROPIC_API_KEY": "shared"}
        assert resolve_messages_api_key(environ) == "dedicated"

    def test_credential_falls_back_to_anthropic_api_key(self) -> None:
        assert resolve_messages_api_key({"ANTHROPIC_API_KEY": "shared"}) == "shared"

    @pytest.mark.parametrize(
        "environ",
        [{}, {"ARTALIZED_MESSAGES_API_KEY": "", "ANTHROPIC_API_KEY": ""}, {"UNRELATED": "x"}],
    )
    def test_credential_absent_or_empty_resolves_to_none(self, environ: dict[str, str]) -> None:
        assert resolve_messages_api_key(environ) is None

    def test_credential_empty_dedicated_value_defers_to_the_shared_one(self) -> None:
        environ = {"ARTALIZED_MESSAGES_API_KEY": "", "ANTHROPIC_API_KEY": "shared"}
        assert resolve_messages_api_key(environ) == "shared"

    def test_credential_default_reads_the_process_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        assert resolve_messages_api_key() == _SECRET

    def test_credential_is_never_read_from_the_workspace(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
    ) -> None:
        monkeypatch.delenv("ARTALIZED_MESSAGES_API_KEY", raising=False)
        (tmp_path / ".env").write_text("ARTALIZED_MESSAGES_API_KEY=from-workspace\n")
        monkeypatch.chdir(tmp_path)
        assert resolve_messages_api_key() is None

    def test_credential_is_not_in_the_claude_code_grants(self) -> None:
        assert "ARTALIZED_MESSAGES_API_KEY" not in claude_code._AGENT_CREDENTIAL_ENV_GRANTS

    def test_credential_is_not_forwarded_to_an_unconfined_node(self) -> None:
        assert not sandbox._is_unconfined_env_allowed("ARTALIZED_MESSAGES_API_KEY")

    def test_credential_is_absent_from_a_built_claude_code_environment(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
    ) -> None:
        backend = get_backend("claude")
        env = backend.credential_env(
            run_id="run",
            pipeline_id="pipeline",
            db_path=None,
            workspace_root=tmp_path,
            exec_cwd=tmp_path,
        )
        assert "ARTALIZED_MESSAGES_API_KEY" not in env


# --- AC-002 steps 2, 4, 5, 6: prompt assembly, JSON parsing and persistence ---

from pathlib import Path  # noqa: E402

from artalized_pipeline import runner  # noqa: E402
from artalized_pipeline.assistant_backends import (  # noqa: E402
    AgentInvocation,
    AgentRouterInvocation,
    single_shot,  # noqa: E402
)
from artalized_pipeline.engine import _validate_and_store_outputs  # noqa: E402
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode  # noqa: E402
from artalized_pipeline.output_schema import OutputField, OutputValidationError  # noqa: E402
from artalized_pipeline.state import SQLiteStateStore  # noqa: E402

_MAPPING = {"haiku": "claude-haiku-5-5"}
_FORBIDDEN_MARKERS = (
    "write_output",
    "read_input",
    "MCP Input Segment",
    "MCP Output Segment",
    "BEGIN FIXED",
    "/translate-skill",
)


def _agent_node(**overrides: Any) -> PipelineNode:
    fields: dict[str, Any] = {
        "id": "translate",
        "type": NodeType.AGENT,
        "prompt": "Translate the text to French.",
        "model": "haiku",
        "single_shot": True,
        "input_map": {"text": "${nodes.begin.output}"},
        "output_schema": {
            "translation": OutputField(type="string", required=True),
            "alternatives": OutputField(type="list", required=False),
        },
    }
    fields.update(overrides)
    return PipelineNode(**fields)


def _config(node: PipelineNode, **overrides: Any) -> PipelineConfig:
    return PipelineConfig(id="pipe", ai_tool="claude", nodes=[node], **overrides)


def _agent_invocation(node: PipelineNode, tmp_path: Path, **overrides: Any) -> AgentInvocation:
    fields: dict[str, Any] = {
        "node": node,
        "pipeline_config": _config(node),
        "workspace_root": tmp_path,
        "model_mapping": _MAPPING,
        "pipeline_id": "pipe",
        "exec_cwd": tmp_path,
        "effective_variable_scope": "run-1",
        "run_id": "run-1",
        "db_path": tmp_path / "state.db",
        "interpolated_inputs": {"text": "good morning"},
    }
    fields.update(overrides)
    return AgentInvocation(**fields)


def _agent_answer(payload: object) -> str:
    return json.dumps(payload)


class TestAgentPrompt:
    """The single-shot agent prompt carries the node's own parts and nothing else."""

    def test_prompt_has_context_inputs_prompt_and_outputs_without_preamble(
        self, tmp_path: Path
    ) -> None:
        node = _agent_node(additional_context="Keep the register formal.")
        config = _config(node, pipeline_context="You are a careful translator.")
        inv = _agent_invocation(node, tmp_path, pipeline_config=config)
        prompt = single_shot.build_agent_prompt(inv)

        assert prompt.startswith("You are a careful translator.")
        assert "good morning" in prompt
        assert "Translate the text to French." in prompt
        assert "Keep the register formal." in prompt
        assert "`translation` (required, string)" in prompt
        assert "`alternatives` (optional, list)" in prompt
        assert "JSON object" in prompt
        for marker in _FORBIDDEN_MARKERS:
            assert marker not in prompt

    def test_prompt_never_names_a_slash_command_for_a_skill_node(self, tmp_path: Path) -> None:
        node = _agent_node(skill="translate-skill", prompt=None)
        inv = _agent_invocation(node, tmp_path)
        prompt = single_shot.build_agent_prompt(inv)
        assert "/translate-skill" not in prompt

    def test_bundle_context_is_included_without_the_mcp_segments(self, tmp_path: Path) -> None:
        bundle = tmp_path / ".artalized" / "nodes" / "translate-skill"
        bundle.mkdir(parents=True)
        (bundle / "context.md").write_text(
            "Own instructions.\n\n"
            "<!-- BEGIN FIXED: MCP INPUT SEGMENT -- copy verbatim -->\nCall write_output.\n"
            "<!-- END FIXED: MCP INPUT SEGMENT -->\n\nMore own text.\n"
        )
        node = _agent_node(skill="translate-skill", prompt=None)
        inv = _agent_invocation(node, tmp_path)
        prompt = single_shot.build_agent_prompt(inv)
        assert "Own instructions." in prompt
        assert "More own text." in prompt
        assert "write_output" not in prompt
        assert "BEGIN FIXED" not in prompt

    def test_a_single_shot_node_interpolates_its_inputs(self) -> None:
        node = _agent_node()
        assert node.interpolates_inputs
        assert runner.resolve_interpolated_inputs(node, {"text": "x"}) == {"text": "x"}


class TestLogicPrompt:
    def test_prompt_carries_context_inputs_question_and_branch_keys(self, tmp_path: Path) -> None:
        node = PipelineNode(
            id="pick",
            type=NodeType.AGENT_ROUTER,
            additional_context="Is the translation acceptable?",
            single_shot=True,
        )
        inv = AgentRouterInvocation(
            node=node,
            pipeline_config=_config(node, pipeline_context="Be strict."),
            workspace_root=tmp_path,
            model_mapping=_MAPPING,
            pipeline_id="pipe",
            exec_cwd=tmp_path,
            effective_variable_scope="run-1",
            branch_keys=["approved", "rejected"],
        )
        prompt = single_shot.build_single_shot_agent_router_prompt(inv, {"draft": "bonjour"})
        assert prompt.startswith("Be strict.")
        assert "draft: bonjour" in prompt
        assert "Is the translation acceptable?" in prompt
        assert '"approved", "rejected"' in prompt
        for marker in _FORBIDDEN_MARKERS:
            assert marker not in prompt


class TestAnswerParsing:
    @pytest.mark.parametrize(
        "answer",
        [
            '{"translation": "bonjour"}',
            '  {"translation": "bonjour"}\n',
            '```json\n{"translation": "bonjour"}\n```',
        ],
    )
    def test_a_bare_or_fenced_object_is_accepted(self, answer: str) -> None:
        assert single_shot.parse_outputs(answer, "translate") == {"translation": "bonjour"}

    @pytest.mark.parametrize("answer", ["not json", "", "[1, 2]", '"text"', "Sure: {}"])
    def test_anything_else_fails_the_node_naming_it(self, answer: str) -> None:
        with pytest.raises(NodeExecutionError, match="translate"):
            single_shot.parse_outputs(answer, "translate")

    def test_null_values_are_dropped_like_write_output(self) -> None:
        parsed = single_shot.parse_outputs('{"a": null, "b": 1}', "translate")
        assert parsed == {"b": 1}


class TestAgentRun:
    def _run(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, answer: str
    ) -> tuple[PipelineNode, SQLiteStateStore, list[httpx.Request]]:
        requests = _install_stub(
            monkeypatch, lambda request: httpx.Response(200, json=_response(answer))
        )
        node = _agent_node()
        output, session_id = MessagesApiBackend(_SECRET).run_agent_node(
            _agent_invocation(node, tmp_path)
        )
        assert output == answer
        assert session_id is None
        return node, SQLiteStateStore(tmp_path / "state.db"), requests

    def test_outputs_are_persisted_where_write_output_puts_them(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        answer = _agent_answer({"translation": "bonjour", "alternatives": ["salut"]})
        node, state, requests = self._run(monkeypatch, tmp_path, answer)

        scope = "nodes.translate.output"
        assert state.get_variable("run-1", scope, "translation") == "bonjour"
        assert state.get_variable_type("run-1", scope, "translation") == "string"
        assert json.loads(state.get_variable("run-1", scope, "alternatives")) == ["salut"]
        assert state.get_variable_type("run-1", scope, "alternatives") == "list"
        body = json.loads(requests[0].content)
        assert "good morning" in body["messages"][0]["content"]
        # Node-exit validation accepts what was persisted, exactly as for write_output.
        _validate_and_store_outputs(node, "translate", answer, tmp_path, state, "run-1")

    def test_the_branch_qualified_identity_is_used_for_the_scope(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        _install_stub(
            monkeypatch,
            lambda request: httpx.Response(200, json=_response('{"translation": "x"}')),
        )
        inv = _agent_invocation(_agent_node(), tmp_path, mcp_node_id="translate#2")
        MessagesApiBackend(_SECRET).run_agent_node(inv)
        state = SQLiteStateStore(tmp_path / "state.db")
        assert state.get_variable("run-1", "nodes.translate#2.output", "translation") == "x"

    def test_a_missing_required_key_fails_node_exit_validation_without_a_retry(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        answer = _agent_answer({"alternatives": ["salut"]})
        node, state, requests = self._run(monkeypatch, tmp_path, answer)
        with pytest.raises(OutputValidationError):
            _validate_and_store_outputs(node, "translate", answer, tmp_path, state, "run-1")
        assert len(requests) == 1

    def test_a_non_json_answer_fails_the_node_and_persists_nothing(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        requests = _install_stub(
            monkeypatch, lambda request: httpx.Response(200, json=_response("I cannot say"))
        )
        node = _agent_node()
        with pytest.raises(NodeExecutionError, match="translate"):
            MessagesApiBackend(_SECRET).run_agent_node(_agent_invocation(node, tmp_path))
        assert len(requests) == 1
        state = SQLiteStateStore(tmp_path / "state.db")
        assert state.list_variables("run-1", "nodes.translate.output") == {}


class TestLogicRun:
    def test_the_branch_key_is_returned_and_inputs_reach_the_prompt(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        requests = _install_stub(
            monkeypatch, lambda request: httpx.Response(200, json=_response("approved"))
        )
        node = PipelineNode(
            id="pick",
            type=NodeType.AGENT_ROUTER,
            additional_context="Is the translation acceptable?",
            model="haiku",
            single_shot=True,
        )
        inv = AgentRouterInvocation(
            node=node,
            pipeline_config=_config(node),
            workspace_root=tmp_path,
            model_mapping=_MAPPING,
            pipeline_id="pipe",
            exec_cwd=tmp_path,
            effective_variable_scope="run-1",
            branch_keys=["approved", "rejected"],
            resolved_inputs={"draft": "bonjour"},
        )
        assert MessagesApiBackend(_SECRET).run_agent_router_node(inv) == "approved"
        prompt = json.loads(requests[0].content)["messages"][0]["content"]
        assert "draft: bonjour" in prompt
