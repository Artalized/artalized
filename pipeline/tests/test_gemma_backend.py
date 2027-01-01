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

"""REQ-PIPELINE-101: the in-process 'gemma' backend against a stub OpenAI-compatible endpoint."""

from __future__ import annotations

import json
import logging
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from artalized_pipeline.assistant_backends import get_backend
from artalized_pipeline.assistant_backends.gemma import (
    DEFAULT_BASE_URL,
    GemmaBackend,
    resolve_endpoint,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.model_mapping import GemmaConfig, ModelMappingError
from artalized_pipeline.models import ContextMode
from artalized_pipeline.node_support import NodeExecutionError

_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
_DELTAS = ["Hel", "lo ", "world"]


class _Sink:
    def __init__(self) -> None:
        self.chunks: list[tuple[str, str]] = []
        self.usage: list[Any] = []

    def emit_chunk(self, kind: str, text: str) -> None:
        self.chunks.append((kind, text))

    def record_usage(self, usage: Any) -> None:
        self.usage.append(usage)


class _Stub:
    """Records requests and answers with a scripted behavior."""

    def __init__(self, behavior: str) -> None:
        self.behavior = behavior
        self.requests: list[dict[str, Any]] = []
        self.paths: list[str] = []
        self.headers: list[dict[str, str]] = []


def _handler_for(stub: _Stub) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            pass

        def do_POST(self) -> None:
            length = int(self.headers["Content-Length"])
            stub.paths.append(self.path)
            stub.headers.append(dict(self.headers.items()))
            stub.requests.append(json.loads(self.rfile.read(length)))
            if stub.behavior == "error":
                self.send_response(500)
                self.send_header("Content-Length", "4")
                self.end_headers()
                self.wfile.write(b"boom")
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for delta in _DELTAS:
                event = {"model": "gemma-4", "choices": [{"delta": {"content": delta}}]}
                self.wfile.write(f"data: {json.dumps(event)}\n\n".encode())
                self.wfile.flush()
            if stub.behavior == "stall":
                time.sleep(3)
                return
            if stub.behavior == "stream_error":
                failure = {"error": {"message": "out of memory"}}
                self.wfile.write(f"data: {json.dumps(failure)}\n\n".encode())
                self.wfile.flush()
                return
            if stub.behavior != "no_usage":
                usage = {
                    "model": "gemma-4",
                    "choices": [],
                    "usage": {"prompt_tokens": 11, "completion_tokens": 3},
                }
                self.wfile.write(f"data: {json.dumps(usage)}\n\n".encode())
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()

    return Handler


@contextmanager
def _endpoint(behavior: str = "ok") -> Iterator[tuple[_Stub, str]]:
    stub = _Stub(behavior)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler_for(stub))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield stub, f"http://127.0.0.1:{server.server_address[1]}/v1"
    finally:
        server.shutdown()
        server.server_close()


def _write_gemma_section(workspace_root: Path, section: dict[str, str]) -> None:
    config_directory = workspace_root / ".artalized"
    config_directory.mkdir(parents=True, exist_ok=True)
    (config_directory / "llm_model_mapping.json").write_text(json.dumps({"gemma": section}))


def _invocation(
    db_path: Path,
    context: ContextMode,
    predecessor: str | None,
    section: dict[str, str] | None = None,
) -> Any:
    _write_gemma_section(db_path.parent, section or {"gemma-4": "gemma-4"})
    return SimpleNamespace(
        workspace_root=db_path.parent,
        node=SimpleNamespace(id="chat", context=context, interactive=False),
        pipeline_config=None,
        model_mapping={"gemma-4": "gemma-4"},
        predecessor_session_id=predecessor,
        db_path=db_path,
        run_id=None,
        node_run_id=None,
        invocation_kind="agent_node",
        assemble_prompt=None,
        _prompt_text="",
    )


def _run(
    backend: GemmaBackend,
    db_path: Path,
    context: ContextMode,
    predecessor: str | None,
    prompt: str,
    section: dict[str, str] | None = None,
) -> tuple[str, str | None]:
    inv = _invocation(db_path, context, predecessor, section)
    inv.assemble_prompt = lambda: prompt
    inv.node.model = "gemma-4"
    return backend.run_agent_node(inv)


@pytest.fixture(autouse=True)
def _resolved_model(monkeypatch: pytest.MonkeyPatch) -> None:
    from artalized_pipeline import runner

    monkeypatch.setattr(runner, "_resolve_model", lambda node, config: "gemma-4")


def test_registers_as_gemma_with_in_process_capabilities() -> None:
    capabilities = get_backend("gemma").capabilities
    assert capabilities.execution == "in_process"
    assert capabilities.records_sessions is True
    assert capabilities.requires_agent_directory is False


def test_engine_and_runner_hold_no_gemma_comparison() -> None:
    for module in ("engine.py", "runner.py"):
        text = (_REPOSITORY_ROOT / "pipeline" / "artalized_pipeline" / module).read_text()
        assert "gemma" not in text.lower()


def test_streams_deltas_posts_to_chat_completions_and_records_usage(tmp_path: Path) -> None:
    with _endpoint() as (stub, url):
        sink = _Sink()
        backend = GemmaBackend(base_url=url)
        from artalized_pipeline.assistant_backends.base import TurnRequest

        result = backend.run_turn(
            TurnRequest("hi", "gemma-4", None, ContextMode.FRESH, "chat", False), sink
        )
    assert stub.paths == ["/v1/chat/completions"]
    assert stub.requests[0]["messages"][-1] == {"role": "user", "content": "hi"}
    assert result.output == "Hello world"
    assert [text for _, text in sink.chunks] == _DELTAS
    assert all(kind == "stdout" for kind, _ in sink.chunks)
    assert (sink.usage[0].input_tokens, sink.usage[0].output_tokens) == (11, 3)
    assert sink.usage[0].served_model == "gemma-4"


def test_missing_usage_block_records_unreported_usage_and_completes() -> None:
    with _endpoint("no_usage") as (_, url):
        sink = _Sink()
        from artalized_pipeline.assistant_backends.base import TurnRequest

        result = GemmaBackend(base_url=url).run_turn(
            TurnRequest("hi", "gemma-4", None, ContextMode.FRESH, "chat", False), sink
        )
    assert result.output == "Hello world"
    assert sink.usage[0].input_tokens is None and sink.usage[0].output_tokens is None


def test_shared_turn_resumes_history_under_a_stable_session_id(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    IdentityStore(db_path)
    with _endpoint() as (stub, url):
        _, first_id = _run(GemmaBackend(base_url=url), db_path, ContextMode.FRESH, None, "one")
        # A backend instance created afterwards resumes from the state store.
        _, second_id = _run(
            GemmaBackend(base_url=url), db_path, ContextMode.SHARED, first_id, "two"
        )
    assert second_id == first_id
    assert [message["content"] for message in stub.requests[1]["messages"]] == [
        "one",
        "Hello world",
        "two",
    ]


def test_fork_turn_gets_new_session_and_leaves_predecessor_unchanged(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    store = IdentityStore(db_path)
    with _endpoint() as (stub, url):
        backend = GemmaBackend(base_url=url)
        _, base_id = _run(backend, db_path, ContextMode.FRESH, None, "one")
        before = store.load_assistant_session_messages(base_id)
        _, fork_id = _run(backend, db_path, ContextMode.FORK, base_id, "two")
    assert fork_id != base_id
    assert [message["content"] for message in stub.requests[1]["messages"]][:2] == [
        "one",
        "Hello world",
    ]
    assert store.load_assistant_session_messages(base_id) == before
    assert len(store.load_assistant_session_messages(fork_id)) == 4


def test_non_2xx_response_fails_naming_endpoint_and_status() -> None:
    with _endpoint("error") as (_, url):
        from artalized_pipeline.assistant_backends.base import TurnRequest

        with pytest.raises(NodeExecutionError) as raised:
            GemmaBackend(base_url=url).run_turn(
                TurnRequest("hi", "gemma-4", None, ContextMode.FRESH, "chat", False), _Sink()
            )
    assert url in str(raised.value) and "500" in str(raised.value)


def test_refused_connection_fails_naming_endpoint() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{probe.getsockname()[1]}/v1"
    from artalized_pipeline.assistant_backends.base import TurnRequest

    with pytest.raises(NodeExecutionError) as raised:
        GemmaBackend(base_url=url).run_turn(
            TurnRequest("hi", "gemma-4", None, ContextMode.FRESH, "chat", False), _Sink()
        )
    assert url in str(raised.value)


def test_stalled_stream_fails_within_the_read_timeout() -> None:
    with _endpoint("stall") as (_, url):
        from artalized_pipeline.assistant_backends.base import TurnRequest

        started = time.monotonic()
        with pytest.raises(NodeExecutionError) as raised:
            GemmaBackend(base_url=url, read_timeout_seconds=0.5).run_turn(
                TurnRequest("hi", "gemma-4", None, ContextMode.FRESH, "chat", False), _Sink()
            )
    assert time.monotonic() - started < 2.5
    assert url in str(raised.value) and "timed out" in str(raised.value)


def test_in_stream_error_event_fails_the_node_and_persists_nothing(tmp_path: Path) -> None:
    from artalized_pipeline.assistant_backends.base import TurnRequest

    with _endpoint("stream_error") as (_, url):
        with pytest.raises(NodeExecutionError) as raised:
            GemmaBackend(base_url=url).run_turn(
                TurnRequest("hi", "gemma-4", None, ContextMode.FRESH, "chat", False), _Sink()
            )
    assert url in str(raised.value) and "out of memory" in str(raised.value)


def test_failed_fork_turn_leaves_no_seeded_history(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    store = IdentityStore(db_path)
    store.append_assistant_session_messages(
        "base", [{"role": "user", "content": "q"}, {"role": "assistant", "content": "a"}]
    )
    with _endpoint("error") as (_, url):
        with pytest.raises(NodeExecutionError):
            _run(GemmaBackend(base_url=url), db_path, ContextMode.FORK, "base", "next")
    with IdentityStore(db_path)._connect() as conn:
        sessions = conn.execute(
            "SELECT DISTINCT session_id FROM assistant_session_messages"
        ).fetchall()
    assert [row["session_id"] for row in sessions] == ["base"]


def test_request_model_field_carries_the_gemma_id_of_the_tier(tmp_path: Path) -> None:
    with _endpoint() as (stub, url):
        _run(
            GemmaBackend(base_url=url),
            tmp_path / "state.db",
            ContextMode.FRESH,
            None,
            "hi",
            section={"gemma-4": "gemma4:27b"},
        )
    assert stub.requests[0]["model"] == "gemma4:27b"


def test_tier_absent_from_section_or_no_tier_raises_naming_the_tier(tmp_path: Path) -> None:
    backend = GemmaBackend()
    with pytest.raises(ModelMappingError, match="opus"):
        backend.resolve_model_id("opus", {"sonnet": "gemma4:27b"})
    with pytest.raises(ModelMappingError, match="no tier"):
        backend.resolve_model_id(None, {"sonnet": "gemma4:27b"})


def test_resolve_endpoint_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    section = GemmaConfig(tiers={}, endpoint="http://section/v1/", api_key_env=None)
    monkeypatch.setenv("ARTALIZED_GEMMA_ENDPOINT", "http://environment/v1/")
    assert resolve_endpoint(section, "http://seam/v1") == "http://environment/v1"
    monkeypatch.delenv("ARTALIZED_GEMMA_ENDPOINT")
    assert resolve_endpoint(section, "http://seam/v1") == "http://section/v1"
    assert resolve_endpoint(None, "http://seam/v1/") == "http://seam/v1"
    assert resolve_endpoint(None) == DEFAULT_BASE_URL


def test_environment_endpoint_beats_section_endpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _endpoint() as (stub_a, url_a), _endpoint() as (stub_b, url_b):
        monkeypatch.setenv("ARTALIZED_GEMMA_ENDPOINT", url_a)
        _run(
            GemmaBackend(),
            tmp_path / "state.db",
            ContextMode.FRESH,
            None,
            "hi",
            section={"gemma-4": "gemma-4", "endpoint": url_b},
        )
    assert stub_a.paths == ["/v1/chat/completions"]
    assert stub_b.paths == []


def test_bearer_header_only_with_api_key_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GEMMA_TEST_KEY", "s3cret")
    with _endpoint() as (stub, url):
        _run(GemmaBackend(base_url=url), tmp_path / "a" / "state.db", ContextMode.FRESH, None, "hi")
        _run(
            GemmaBackend(base_url=url),
            tmp_path / "b" / "state.db",
            ContextMode.FRESH,
            None,
            "hi",
            section={"gemma-4": "gemma-4", "api_key_env": "GEMMA_TEST_KEY"},
        )
    assert "Authorization" not in stub.headers[0]
    assert stub.headers[1]["Authorization"] == "Bearer s3cret"


@pytest.mark.parametrize("value", [None, ""])
def test_unset_or_empty_api_key_variable_is_refused_naming_only_the_variable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("GEMMA_TEST_KEY", raising=False)
    else:
        monkeypatch.setenv("GEMMA_TEST_KEY", value)
    with _endpoint() as (stub, url):
        with pytest.raises(NodeExecutionError, match="GEMMA_TEST_KEY"):
            _run(
                GemmaBackend(base_url=url),
                tmp_path / "state.db",
                ContextMode.FRESH,
                None,
                "hi",
                section={"gemma-4": "gemma-4", "api_key_env": "GEMMA_TEST_KEY"},
            )
    assert stub.paths == []


def test_api_key_never_appears_in_failure_reason_or_logs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("GEMMA_TEST_KEY", "s3cret")
    with caplog.at_level(logging.DEBUG), _endpoint("error") as (_, url):
        with pytest.raises(NodeExecutionError) as raised:
            _run(
                GemmaBackend(base_url=url),
                tmp_path / "state.db",
                ContextMode.FRESH,
                None,
                "hi",
                section={"gemma-4": "gemma-4", "api_key_env": "GEMMA_TEST_KEY"},
            )
    assert "500" in str(raised.value) and url in str(raised.value)
    assert "s3cret" not in str(raised.value)
    assert "s3cret" not in caplog.text


class _ModelsStub:
    """Answers ``GET /v1/models`` with a status and a list of served ids."""

    def __init__(self, status: int, served: list[str]) -> None:
        self.status = status
        self.served = served
        self.paths: list[str] = []
        self.authorizations: list[str | None] = []


@contextmanager
def _models_endpoint(status: int, served: list[str]) -> Iterator[tuple[_ModelsStub, str]]:
    stub = _ModelsStub(status, served)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            pass

        def do_GET(self) -> None:
            stub.paths.append(self.path)
            stub.authorizations.append(self.headers.get("Authorization"))
            body = json.dumps({"data": [{"id": name} for name in stub.served]}).encode()
            self.send_response(stub.status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield stub, f"http://127.0.0.1:{server.server_address[1]}/v1"
    finally:
        server.shutdown()
        server.server_close()


def _validate(
    monkeypatch: pytest.MonkeyPatch,
    workspace_root: Path,
    section: dict[str, str],
    node_tiers: list[str | None],
    backend: GemmaBackend | None = None,
) -> list[str]:
    from artalized_pipeline import engine, runner

    _write_gemma_section(workspace_root, section)
    nodes = [
        SimpleNamespace(id=f"node{index}", model=tier) for index, tier in enumerate(node_tiers)
    ]
    monkeypatch.setattr(engine, "_contract_nodes", lambda config: config.nodes)
    monkeypatch.setattr(runner, "_resolve_model", lambda node, config: node.model)
    errors: list[str] = []
    (backend or GemmaBackend()).validate_binding(
        SimpleNamespace(nodes=nodes), workspace_root, errors
    )
    return errors


def test_validate_binding_passes_when_endpoint_lists_every_resolved_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _models_endpoint(200, ["g-small", "g-large", "other"]) as (stub, url):
        errors = _validate(
            monkeypatch,
            tmp_path,
            {"small": "g-small", "large": "g-large", "endpoint": url},
            ["small", "large", "small"],
        )
    assert errors == []
    assert stub.paths == ["/v1/models"]


def test_validate_binding_names_a_model_the_endpoint_does_not_serve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _models_endpoint(200, ["g-small"]) as (_, url):
        errors = _validate(
            monkeypatch,
            tmp_path,
            {"small": "g-small", "large": "g-large", "endpoint": url},
            ["small", "large"],
        )
    assert len(errors) == 1
    assert "g-large" in errors[0] and "'large'" in errors[0] and url in errors[0]


def test_validate_binding_refuses_a_non_2xx_listing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _models_endpoint(503, []) as (_, url):
        errors = _validate(monkeypatch, tmp_path, {"small": "g-small", "endpoint": url}, ["small"])
    assert len(errors) == 1
    assert url in errors[0] and "503" in errors[0]


def test_validate_binding_refuses_an_unreachable_endpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{probe.getsockname()[1]}/v1"
    errors = _validate(monkeypatch, tmp_path, {"small": "g-small", "endpoint": url}, ["small"])
    assert len(errors) == 1
    assert url in errors[0]


def test_validate_binding_refuses_an_unset_key_without_probing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("GEMMA_TEST_KEY", raising=False)
    with _models_endpoint(200, ["g-small"]) as (stub, url):
        errors = _validate(
            monkeypatch,
            tmp_path,
            {"small": "g-small", "endpoint": url, "api_key_env": "GEMMA_TEST_KEY"},
            ["small"],
        )
    assert len(errors) == 1 and "GEMMA_TEST_KEY" in errors[0]
    assert stub.paths == []


def test_validate_binding_sends_the_bearer_header_and_never_echoes_the_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GEMMA_TEST_KEY", "s3cret")
    with _models_endpoint(200, ["other"]) as (stub, url):
        errors = _validate(
            monkeypatch,
            tmp_path,
            {"small": "g-small", "endpoint": url, "api_key_env": "GEMMA_TEST_KEY"},
            ["small"],
        )
    assert stub.authorizations == ["Bearer s3cret"]
    assert errors and "s3cret" not in " ".join(errors)


def test_validate_binding_refuses_untiered_and_undeclared_nodes_without_probing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _models_endpoint(200, ["g-small"]) as (stub, url):
        errors = _validate(
            monkeypatch,
            tmp_path,
            {"small": "g-small", "endpoint": url},
            [None, "huge", "small"],
        )
    assert len(errors) == 2
    assert "node0" in errors[0] and "node1" in errors[1] and "'huge'" in errors[1]
    assert stub.paths == []


def test_validate_binding_reports_a_malformed_section(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artalized_pipeline import engine, runner

    (tmp_path / ".artalized").mkdir()
    (tmp_path / ".artalized" / "llm_model_mapping.json").write_text(json.dumps({"gemma": []}))
    monkeypatch.setattr(engine, "_contract_nodes", lambda config: [])
    monkeypatch.setattr(runner, "_resolve_model", lambda node, config: None)
    errors: list[str] = []
    GemmaBackend().validate_binding(SimpleNamespace(nodes=[]), tmp_path, errors)
    assert len(errors) == 1


def test_startup_with_a_gemma_binding_on_an_unreachable_endpoint_records_no_node_run(
    tmp_path: Path,
) -> None:
    from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
    from tests.test_implicit_binding_resolution import (
        PACK,
        _write_binding,
        _write_pack_manifest,
        _write_pack_pipeline,
    )

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{probe.getsockname()[1]}/v1"
    _write_gemma_section(tmp_path, {"gemma-4": "g-small", "endpoint": url})
    _write_pack_manifest(tmp_path)
    path = _write_pack_pipeline(
        tmp_path,
        "wrapper",
        ["analyse"],
        agent_environment="ambient",
        agent_environment_reason="Exercises the gemma startup check, not isolation.",
    )
    _write_binding(
        tmp_path, "wrapper", "default", resolve={"analyse": f"{PACK}:analyse"}, ai_tool="gemma"
    )
    with pytest.raises(PipelineStartupError) as raised:
        validate_pipeline_startup(tmp_path, path)
    assert url in str(raised.value)
    assert not (tmp_path / ".artalized" / "state.db").exists()


class _ScriptedStub:
    """Answers each POST with the next scripted ``(status, content)``; records the bodies."""

    def __init__(self, script: list[tuple[int, str]]) -> None:
        self.script = list(script)
        self.requests: list[dict[str, Any]] = []


@contextmanager
def _scripted_endpoint(script: list[tuple[int, str]]) -> Iterator[tuple[_ScriptedStub, str]]:
    stub = _ScriptedStub(script)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            pass

        def do_POST(self) -> None:
            length = int(self.headers["Content-Length"])
            stub.requests.append(json.loads(self.rfile.read(length)))
            status, content = stub.script.pop(0)
            body = (
                json.dumps({"choices": [{"message": {"content": content}}]})
                if status == 200
                else content
            ).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield stub, f"http://127.0.0.1:{server.server_address[1]}/v1"
    finally:
        server.shutdown()
        server.server_close()


def _schema_reply(branch: str) -> tuple[int, str]:
    return 200, json.dumps({"branch": branch})


def _logic_run(
    db_path: Path,
    url: str,
    context: ContextMode = ContextMode.FRESH,
    predecessor: str | None = None,
    pipeline_context: str = "",
    resolved_inputs: dict[str, str] | None = None,
) -> str:
    inv = _invocation(db_path, context, predecessor)
    inv.node.model = "gemma-4"
    inv.node.additional_context = "Is the report clean?"
    inv.pipeline_config = SimpleNamespace(pipeline_context=pipeline_context)
    inv.branch_keys = ["yes", "no"]
    inv.resolved_inputs = resolved_inputs
    return GemmaBackend(base_url=url).run_agent_router_node(inv)


def test_logic_prompt_carries_question_keys_inputs_and_pipeline_context_on_new_session(
    tmp_path: Path,
) -> None:
    with _scripted_endpoint([_schema_reply("yes")]) as (stub, url):
        _logic_run(
            tmp_path / "state.db",
            url,
            pipeline_context="PIPELINE-CONTEXT",
            resolved_inputs={"report": "R-VALUE"},
        )
    prompt = stub.requests[0]["messages"][-1]["content"]
    assert prompt.startswith("PIPELINE-CONTEXT")
    for expected in ("Is the report clean?", '"yes"', '"no"', "report: R-VALUE"):
        assert expected in prompt


def test_shared_logic_turn_carries_predecessor_messages_and_no_pipeline_context(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "state.db"
    IdentityStore(db_path)
    with _endpoint() as (_, agent_url):
        _, session_id = _run(
            GemmaBackend(base_url=agent_url), db_path, ContextMode.FRESH, None, "one"
        )
    with _scripted_endpoint([_schema_reply("no")]) as (stub, url):
        branch = _logic_run(
            db_path, url, ContextMode.SHARED, session_id, pipeline_context="PIPELINE-CONTEXT"
        )
    messages = [message["content"] for message in stub.requests[0]["messages"]]
    assert branch == "no"
    assert messages[:2] == ["one", "Hello world"]
    assert "PIPELINE-CONTEXT" not in messages[-1]


def test_schema_request_constrains_branch_to_the_declared_keys(tmp_path: Path) -> None:
    with _scripted_endpoint([_schema_reply('"yes"')]) as (stub, url):
        branch = _logic_run(tmp_path / "state.db", url)
    response_format = stub.requests[0]["response_format"]
    schema = response_format["json_schema"]["schema"]
    assert branch == "yes"
    assert response_format["type"] == "json_schema"
    assert schema["required"] == ["branch"]
    assert schema["properties"]["branch"] == {"type": "string", "enum": ["yes", "no"]}


@pytest.mark.parametrize("reply", ["maybe", "yes or no", "YES", ""])
def test_a_branch_that_is_not_exactly_one_declared_key_fails_quoting_the_reply(
    tmp_path: Path, reply: str
) -> None:
    with _scripted_endpoint([_schema_reply(reply)]) as (stub, url):
        with pytest.raises(NodeExecutionError) as raised:
            _logic_run(tmp_path / "state.db", url)
    assert "chat" in str(raised.value)
    assert "yes" in str(raised.value) and "no" in str(raised.value)
    assert json.dumps({"branch": reply}) in str(raised.value)
    assert len(stub.requests) == 1


@pytest.mark.parametrize("reply", ["not json", '["yes"]', '{"branch": 3}', '{"other": "yes"}'])
def test_a_schema_reply_that_is_not_an_object_with_a_string_branch_fails_without_retry(
    tmp_path: Path, reply: str
) -> None:
    with _scripted_endpoint([(200, reply)]) as (stub, url):
        with pytest.raises(NodeExecutionError) as raised:
            _logic_run(tmp_path / "state.db", url)
    assert reply in str(raised.value)
    assert len(stub.requests) == 1


@pytest.mark.parametrize("status", [400, 422])
def test_unsupported_schema_mode_retries_once_as_plain_text(tmp_path: Path, status: int) -> None:
    with _scripted_endpoint([(status, "no schema"), (200, ' "no" ')]) as (stub, url):
        branch = _logic_run(tmp_path / "state.db", url)
    assert branch == "no"
    assert len(stub.requests) == 2
    assert "response_format" in stub.requests[0]
    assert "response_format" not in stub.requests[1]
    assert stub.requests[0]["messages"] == stub.requests[1]["messages"]


def test_plain_text_fallback_rejects_a_reply_naming_two_keys(tmp_path: Path) -> None:
    with _scripted_endpoint([(400, "no schema"), (200, "yes, not no")]) as (stub, url):
        with pytest.raises(NodeExecutionError) as raised:
            _logic_run(tmp_path / "state.db", url)
    assert "yes, not no" in str(raised.value)
    assert len(stub.requests) == 2


def test_other_failures_do_not_retry(tmp_path: Path) -> None:
    with _scripted_endpoint([(500, "boom")]) as (stub, url):
        with pytest.raises(NodeExecutionError) as raised:
            _logic_run(tmp_path / "state.db", url)
    assert "500" in str(raised.value)
    assert len(stub.requests) == 1
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        refused = f"http://127.0.0.1:{probe.getsockname()[1]}/v1"
    with pytest.raises(NodeExecutionError):
        _logic_run(tmp_path / "state.db", refused)
