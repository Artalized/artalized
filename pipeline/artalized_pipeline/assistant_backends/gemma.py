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

"""In-process assistant backend for Gemma 4 on an OpenAI-compatible endpoint (REQ-PIPELINE-101).

The backend sends the node's assembled prompt to ``{base_url}/chat/completions`` over plain
HTTP (Ollama, vLLM and the Gemini API all serve it), streams the reply as stdout chunks,
records the usage the endpoint reports and keeps the multi-turn message history of a session
in the engine state store, so a text-only agent node runs on Gemma without engine changes.
An agent_router node asks for a schema-constrained ``branch`` answer (REQ-PIPELINE-105) and accepts
exactly one declared branch key. It makes no network access beyond its configured endpoint.
"""

from __future__ import annotations

import http.client
import json
import os
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from ..identity import IdentityStore
from ..model_mapping import GemmaConfig, ModelMappingError, load_gemma_config
from ..models import ContextMode
from ..node_support import (
    NodeExecutionError,
    NodeUsage,
    compose_agent_router_prompt,
)
from .base import (
    AgentRouterInvocation,
    BackendCapabilities,
    InProcessBackend,
    TurnRequest,
    TurnResult,
    TurnSink,
    _NodeInvocation,
    _RunnerTurnSink,
)

DEFAULT_BASE_URL = "http://127.0.0.1:11434/v1"
ENDPOINT_ENVIRONMENT_VARIABLE = "ARTALIZED_GEMMA_ENDPOINT"
DEFAULT_CONNECT_TIMEOUT_SECONDS = 10.0
# Idle time allowed between streamed bytes, so a long but live generation is not cut off.
DEFAULT_READ_TIMEOUT_SECONDS = 120.0
_ERROR_BODY_EXCERPT_LENGTH = 200
# Statuses an endpoint without structured-output support answers a ``response_format`` with.
_STRUCTURED_OUTPUT_REJECTED_STATUSES = (400, 422)


class _StructuredOutputRejected(NodeExecutionError):
    """The endpoint answered a ``response_format`` request with HTTP 400 or 422."""


def _branch_response_format(branch_keys: list[str]) -> dict[str, Any]:
    """The ``response_format`` asking for an object whose ``branch`` is one declared key."""
    return {
        "type": "json_schema",
        "json_schema": {
            "name": "branch_decision",
            "strict": True,
            "schema": {
                "type": "object",
                "properties": {"branch": {"type": "string", "enum": list(branch_keys)}},
                "required": ["branch"],
                "additionalProperties": False,
            },
        },
    }


def _strip_one_quote_pair(value: str) -> str:
    """Trim whitespace, then one pair of matching surrounding quotes."""
    trimmed = value.strip()
    if len(trimmed) >= 2 and trimmed[0] == trimmed[-1] and trimmed[0] in "\"'":
        trimmed = trimmed[1:-1]
    return trimmed


def _decision_value(node_id: str, branch_keys: list[str], raw_reply: str, value: str) -> str:
    """Return ``value`` when it equals a declared key exactly; otherwise fail quoting the reply."""
    decision = _strip_one_quote_pair(value)
    if decision not in branch_keys:
        raise NodeExecutionError(
            f"node '{node_id}': gemma reply is not exactly one declared branch key "
            f"(declared: {', '.join(branch_keys)}); reply: {raw_reply}"
        )
    return decision


def _schema_branch_value(node_id: str, branch_keys: list[str], raw_reply: str) -> str:
    """Read the ``branch`` string out of a schema-mode reply and validate it."""
    try:
        parsed = json.loads(raw_reply)
    except ValueError:
        parsed = None
    branch = parsed.get("branch") if isinstance(parsed, dict) else None
    if not isinstance(branch, str):
        raise NodeExecutionError(
            f"node '{node_id}': gemma reply is not a JSON object with a string 'branch' "
            f"(declared: {', '.join(branch_keys)}); reply: {raw_reply}"
        )
    return _decision_value(node_id, branch_keys, raw_reply, branch)


def resolve_endpoint(section: GemmaConfig | None, fallback: str | None = None) -> str:
    """Resolve the endpoint: environment variable, section endpoint, fallback seam, default."""
    chosen = (
        os.environ.get(ENDPOINT_ENVIRONMENT_VARIABLE)
        or (section.endpoint if section is not None else None)
        or fallback
        or DEFAULT_BASE_URL
    )
    return chosen.rstrip("/")


def _credential_problem(section: GemmaConfig | None) -> str | None:
    """The refusal text when the section names an API-key variable that is unset or empty."""
    variable = section.api_key_env if section is not None else None
    problem = None
    if variable and not os.environ.get(variable):
        problem = f"gemma api_key_env '{variable}' is not set or is empty in the environment"
    return problem


def _auth_headers(section: GemmaConfig | None) -> dict[str, str]:
    """The bearer header when the section names an API-key variable; none otherwise."""
    problem = _credential_problem(section)
    if problem:
        raise NodeExecutionError(problem)
    headers: dict[str, str] = {}
    if section is not None and section.api_key_env:
        headers["Authorization"] = f"Bearer {os.environ[section.api_key_env]}"
    return headers


class _SessionHistory:
    """Message history by session id: in the state store, or in memory without one."""

    def __init__(self, store: IdentityStore | None, memory: dict[str, list[dict[str, str]]]):
        self._store = store
        self._memory = memory

    def load(self, session_id: str) -> list[dict[str, str]]:
        if self._store is not None:
            return self._store.load_assistant_session_messages(session_id)
        return list(self._memory.get(session_id, []))

    def append(self, session_id: str, messages: list[dict[str, str]]) -> None:
        if self._store is not None:
            self._store.append_assistant_session_messages(session_id, messages)
        else:
            self._memory.setdefault(session_id, []).extend(messages)


class GemmaBackend(InProcessBackend):
    """Serve agent turns from a local OpenAI-compatible chat completions endpoint."""

    name = "gemma"
    capabilities = BackendCapabilities(
        execution="in_process", records_sessions=True, requires_agent_directory=False
    )

    def __init__(
        self,
        base_url: str | None = None,
        connect_timeout_seconds: float = DEFAULT_CONNECT_TIMEOUT_SECONDS,
        read_timeout_seconds: float = DEFAULT_READ_TIMEOUT_SECONDS,
    ) -> None:
        self.__base_url = base_url
        self.__connect_timeout = connect_timeout_seconds
        self.__read_timeout = read_timeout_seconds
        self.__memory_history: dict[str, list[dict[str, str]]] = {}

    def run_turn(self, request: TurnRequest, sink: TurnSink) -> TurnResult:
        endpoint = resolve_endpoint(None, self.__base_url)
        return self.__converse(
            request, sink, _SessionHistory(None, self.__memory_history), endpoint, {}
        )

    def resolve_model_id(self, logical: str | None, model_mapping: dict[str, str]) -> str | None:
        """Look the tier up in the given tier map; the Claude id is never substituted."""
        if not logical or logical not in model_mapping:
            tier = f"tier '{logical}'" if logical else "no tier"
            raise ModelMappingError(
                f"gemma has no model id for {tier}; declare it in the 'gemma' section of "
                f"llm_model_mapping.json (declared: {', '.join(sorted(model_mapping)) or 'none'})"
            )
        return model_mapping[logical]

    def validate_binding(self, config: Any, workspace_root: Path, errors: list[str]) -> None:
        """Refuse at startup a tier, credential or endpoint the run could not use (D-8, D-9)."""
        from .. import engine
        from .. import runner as _runner

        try:
            section = load_gemma_config(workspace_root)
        except ModelMappingError as exc:
            errors.append(str(exc))
            return
        resolved_ids: dict[str, str] = {}
        problems_before = len(errors)
        for node in engine._contract_nodes(config):
            tier = _runner._resolve_model(node, config)
            if not tier or tier not in section.tiers:
                shown = f"tier '{tier}'" if tier else "no tier"
                errors.append(
                    f"node '{node.id}' has {shown}, which the 'gemma' section of "
                    f"llm_model_mapping.json does not declare"
                )
            else:
                resolved_ids.setdefault(section.tiers[tier], tier)
        credential_problem = _credential_problem(section)
        if credential_problem:
            errors.append(credential_problem)
        if len(errors) == problems_before and resolved_ids:
            self.__check_served_models(
                resolve_endpoint(section, self.__base_url), section, resolved_ids, errors
            )

    def __check_served_models(
        self,
        endpoint: str,
        section: GemmaConfig,
        resolved_ids: dict[str, str],
        errors: list[str],
    ) -> None:
        """List ``{endpoint}/models`` once and flag each resolved id the endpoint does not serve."""
        listing = f"{endpoint}/models"
        connection: http.client.HTTPConnection | None = None
        try:
            connection = self.__connect(listing)
            connection.request(
                "GET",
                urlsplit(listing).path,
                headers={"Accept": "application/json", **_auth_headers(section)},
            )
            response = connection.getresponse()
            if not 200 <= response.status < 300:
                errors.append(f"gemma endpoint {listing} returned HTTP {response.status}")
                return
            served = {entry.get("id") for entry in json.loads(response.read()).get("data") or []}
        except (OSError, http.client.HTTPException, ValueError, AttributeError) as exc:
            errors.append(f"gemma endpoint {listing} is not usable: {exc}")
            return
        finally:
            if connection is not None:
                connection.close()
        for model_id, tier in resolved_ids.items():
            if model_id not in served:
                errors.append(
                    f"gemma model '{model_id}' (tier '{tier}') is not served by endpoint {endpoint}"
                )

    def _model_id(self, inv: _NodeInvocation, section: GemmaConfig | None = None) -> str | None:
        """Resolve the node's tier through the given gemma section, or the workspace's."""
        from .. import runner as _runner

        section = section or load_gemma_config(inv.workspace_root)
        return self.resolve_model_id(
            _runner._resolve_model(inv.node, inv.pipeline_config), section.tiers
        )

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        """Decide a branch: schema-constrained first, plain text when the endpoint has no schema mode."""
        from .. import runner as _runner

        node = inv.node
        new_session = _runner._is_new_session(node.context, inv.predecessor_session_id)
        # A Gemma turn has no read_input tool, so the resolved inputs are always embedded.
        prompt = compose_agent_router_prompt(
            node.additional_context or "",
            inv.branch_keys,
            resolved_inputs=inv.resolved_inputs,
            pipeline_context=inv.pipeline_config.pipeline_context if new_session else None,
        )
        try:
            reply = self._turn(inv, prompt, _branch_response_format(inv.branch_keys)).output
            branch = _schema_branch_value(node.id, inv.branch_keys, reply)
        except _StructuredOutputRejected:
            reply = self._turn(inv, prompt).output
            branch = _decision_value(node.id, inv.branch_keys, reply, reply)
        return branch

    def _turn(
        self,
        inv: _NodeInvocation,
        prompt: str,
        response_format: dict[str, Any] | None = None,
    ) -> TurnResult:
        """Run the turn with its history in the state store of the invocation's database."""
        section = load_gemma_config(inv.workspace_root)
        request = TurnRequest(
            prompt=prompt,
            model_id=self._model_id(inv, section),
            predecessor_session_id=inv.predecessor_session_id,
            context=inv.node.context,
            node_id=inv.node.id,
            interactive=bool(getattr(inv.node, "interactive", False)),
        )
        store = IdentityStore(inv.db_path) if inv.db_path is not None else None
        history = _SessionHistory(store, self.__memory_history)
        endpoint = resolve_endpoint(section, self.__base_url)
        return self.__converse(
            request,
            _RunnerTurnSink(inv),
            history,
            endpoint,
            _auth_headers(section),
            response_format,
        )

    def __converse(
        self,
        request: TurnRequest,
        sink: TurnSink,
        history: _SessionHistory,
        base_url: str,
        auth_headers: dict[str, str],
        response_format: dict[str, Any] | None = None,
    ) -> TurnResult:
        session_id, seed_from = self.__session_id(request)
        messages = history.load(seed_from) if seed_from else []
        messages.append({"role": "user", "content": request.prompt})
        answer = self.__stream_completion(
            request, sink, messages, base_url, auth_headers, response_format
        )
        # A fork is seeded and the turn recorded in one append, only after the request succeeded.
        history.append(
            session_id,
            [
                *(messages[:-1] if seed_from != session_id else []),
                {"role": "user", "content": request.prompt},
                {"role": "assistant", "content": answer},
            ],
        )
        return TurnResult(output=answer, session_id=session_id)

    @staticmethod
    def __session_id(request: TurnRequest) -> tuple[str, str | None]:
        """Return the turn's session id and the session whose history it starts from.

        A shared turn reuses the predecessor's id; a fork gets a new id seeded from the
        predecessor; any other turn gets a new id with no history.
        """
        predecessor = request.predecessor_session_id
        if predecessor and request.context == ContextMode.SHARED:
            return predecessor, predecessor
        fork_source = predecessor if predecessor and request.context == ContextMode.FORK else None
        return uuid.uuid4().hex, fork_source

    def __stream_completion(
        self,
        request: TurnRequest,
        sink: TurnSink,
        messages: list[dict[str, str]],
        base_url: str,
        auth_headers: dict[str, str],
        response_format: dict[str, Any] | None = None,
    ) -> str:
        endpoint = f"{base_url}/chat/completions"
        payload: dict[str, Any] = {
            "model": request.model_id,
            "messages": messages,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if response_format is not None:
            payload["response_format"] = response_format
        body = json.dumps(payload)
        prefix = f"node '{request.node_id}': gemma endpoint {endpoint}"
        parts: list[str] = []
        usage: dict[str, Any] | None = None
        served_model: str | None = None
        connection: http.client.HTTPConnection | None = None
        try:
            connection = self.__connect(endpoint)
            connection.request(
                "POST",
                urlsplit(endpoint).path,
                body=body,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    **auth_headers,
                },
            )
            response = connection.getresponse()
            if not 200 <= response.status < 300:
                excerpt = response.read(_ERROR_BODY_EXCERPT_LENGTH).decode("utf-8", "replace")
                failure = (
                    _StructuredOutputRejected
                    if response_format is not None
                    and response.status in _STRUCTURED_OUTPUT_REJECTED_STATUSES
                    else NodeExecutionError
                )
                raise failure(f"{prefix} returned HTTP {response.status}: {excerpt}")
            if "json" in (response.getheader("Content-Type") or "") and "event-stream" not in (
                response.getheader("Content-Type") or ""
            ):
                events: Any = [json.loads(response.read())]
            else:
                events = self.__server_sent_events(response)
            for event in events:
                if event.get("error"):
                    raise NodeExecutionError(f"{prefix} reported an error: {event['error']}")
                served_model = event.get("model") or served_model
                usage = event.get("usage") or usage
                for choice in event.get("choices") or []:
                    delta = (choice.get("delta") or choice.get("message") or {}).get("content")
                    if delta:
                        parts.append(delta)
                        sink.emit_chunk("stdout", delta)
        except TimeoutError as exc:
            raise NodeExecutionError(
                f"{prefix} timed out after {self.__read_timeout:g}s without data"
            ) from exc
        except (OSError, http.client.HTTPException, ValueError) as exc:
            raise NodeExecutionError(f"{prefix} failed: {exc}") from exc
        finally:
            if connection is not None:
                connection.close()
        sink.record_usage(self.__usage(usage, served_model))
        return "".join(parts)

    def __connect(self, endpoint: str) -> http.client.HTTPConnection:
        parts = urlsplit(endpoint)
        connection_class = (
            http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
        )
        connection = connection_class(
            parts.hostname or "", parts.port, timeout=self.__connect_timeout
        )
        connection.connect()
        if connection.sock is not None:
            connection.sock.settimeout(self.__read_timeout)
        return connection

    @staticmethod
    def __server_sent_events(response: http.client.HTTPResponse) -> Any:
        for raw_line in response:
            line = raw_line.decode("utf-8", "replace").strip()
            if not line.startswith("data:"):
                continue
            payload = line[len("data:") :].strip()
            if payload == "[DONE]":
                break
            yield json.loads(payload)

    @staticmethod
    def __usage(usage: dict[str, Any] | None, served_model: str | None) -> NodeUsage:
        if not usage:
            # No usage block: the ledger row records the invocation as usage-unreported.
            return NodeUsage()
        return NodeUsage(
            input_tokens=usage.get("prompt_tokens"),
            output_tokens=usage.get("completion_tokens"),
            served_model=served_model,
        )
