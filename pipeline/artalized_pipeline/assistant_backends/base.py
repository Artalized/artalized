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

"""Assistant-backend contract: how the engine drives one coding assistant.

A backend owns everything specific to one coding assistant (its CLI argv or
SDK calls, session handling, model-tier resolution, sandbox needs). The runner
owns the shared services every backend uses -- sandboxed process launch, MCP
config, chunk and usage persistence -- and looks them up at call time, so a
backend never binds them by value.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Literal, Protocol

from ..node_support import parse_branch_key

if TYPE_CHECKING:
    from ..models import PipelineConfig, PipelineNode


@dataclass(frozen=True)
class BackendCapabilities:
    """Declared properties the engine reads instead of comparing ``ai_tool`` names."""

    records_sessions: bool = True
    requires_agent_directory: bool = True
    supports_session_control: bool = False
    grants_oauth_session: bool = False
    execution: Literal["subprocess", "in_process"] = "subprocess"
    # The per-node reroute kinds this backend accepts: ``single_shot`` (REQ-FEATURE-004: a
    # node declaring ``single_shot`` may be served by the Messages API instead of this
    # backend) and ``batch`` (REQ-PIPELINE-131: a ``batch`` node is submitted to the Message
    # Batches API). Empty for a backend that runs every node as declared.
    reroutes: frozenset[str] = frozenset()

    @property
    def single_shot_reroute(self) -> bool:
        """Whether the backend re-routes a ``single_shot`` node to the Messages API."""
        return "single_shot" in self.reroutes

    @property
    def batch_reroute(self) -> bool:
        """Whether the backend re-routes a ``batch`` node to the Message Batches API."""
        return "batch" in self.reroutes


@dataclass(frozen=True)
class _NodeInvocation:
    """Parameters shared by every AI-invoking node entry point."""

    node: "PipelineNode"
    pipeline_config: "PipelineConfig"
    workspace_root: Path
    model_mapping: dict[str, str]
    pipeline_id: str
    exec_cwd: Path
    effective_variable_scope: str
    predecessor_session_id: str | None = None
    upstream_input: str | None = None
    node_run_id: str | None = None
    run_id: str | None = None
    db_path: Path | None = None
    invocation_kind: str = "agent_node"
    engine_default_cache_ttl: Any = None
    # Builds the prompt text the Claude argv would carry after ``-p``; filled
    # in by the runner so an in-process backend needs no prompt logic of its own.
    assemble_prompt: Callable[[], str] | None = None


@dataclass(frozen=True)
class AgentInvocation(_NodeInvocation):
    """Inputs of ``execute_agent_node``."""

    registry: Any = None
    mcp_node_id: str | None = None
    interpolated_inputs: dict[str, str] | None = None
    # Resolved named inputs the node is wired to; the scripted mock agent sees
    # them as ``name: value`` lines so an exercise can route on them.
    named_inputs: dict[str, str] | None = None


@dataclass(frozen=True)
class AgentRouterInvocation(_NodeInvocation):
    """Inputs of ``execute_agent_router_node``."""

    branch_keys: list[str] = field(default_factory=list)
    # The node's resolved ``input:`` values; read by any backend whose turn has
    # no ``read_input`` tool: a ``single_shot`` node, and every gemma agent_router node.
    resolved_inputs: dict[str, str] | None = None


class AssistantBackend(ABC):
    """One pluggable coding assistant."""

    name: str
    capabilities: BackendCapabilities

    @abstractmethod
    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        """Run an agent node; return ``(output, session_id)``."""

    @abstractmethod
    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        """Run an agent_router node; return the chosen branch key."""

    def validate_binding(self, config: Any, workspace_root: Path, errors: list[str]) -> None:
        """Append backend-specific binding problems to ``errors`` (default: none)."""

    def offered_context_from_event(self, event: dict) -> Any:
        """Return an ``OfferedContext`` parsed from a stream event, or ``None``.

        Optional (REQ-PLATFORM-062): a backend that cannot report what it
        offered keeps the default, and its invocations record ``unreported``.
        """
        return None

    def resolve_model_id(self, logical: str | None, model_mapping: dict[str, str]) -> str | None:
        """Resolve a logical model tier to this backend's model id."""
        if not logical:
            return None
        from ..model_mapping import resolve_model

        return resolve_model(logical, model_mapping)

    def sandbox_runtime_paths(self) -> tuple[Path, ...]:
        """Extra host paths the assistant needs readable inside the sandbox."""
        return ()

    def sandbox_executables(self) -> dict[str, Path]:
        """Executables the sandbox must expose, by command name."""
        return {}

    def credential_env(
        self,
        *,
        run_id: str,
        pipeline_id: str,
        db_path: "Path | None",
        workspace_root: Path,
        exec_cwd: Path,
    ) -> dict[str, str]:
        """Credential environment variables to grant the assistant."""
        return {}

    def ensure_session_reachable(
        self,
        env: dict[str, str],
        *,
        pipeline_id: str,
        db_path: "Path | None",
        run_id: str,
        workspace_root: Path,
    ) -> None:
        """Raise when the assistant has no way to authenticate, before any spawn.

        ``env`` is the granted plus conveyed credential environment. The
        default never refuses: backends that need no login (mock, scripted,
        noop) inherit it.
        """

    def needs_pack_login_grant(self, workspace_root: Path) -> bool:
        """Whether the steps of a pack need the pack to be allowed to use a login of the host."""
        return False

    def missing_login_at_run_start(
        self,
        *,
        pipeline_id: str,
        db_path: "Path | None",
        run_id: str | None,
        workspace_root: Path,
        step_pack: str,
    ) -> str | None:
        """Return what gives the steps of *step_pack* a login when a run starts without, or ``None``.

        *step_pack* is the pack that holds the steps, which for a called pipeline can be another
        one than the run's. Reads only: it neither copies nor renews a login. The default needs
        no login.
        """
        return None

    def credential_paths(self, env: dict[str, str]) -> tuple[Path, ...]:
        """Writable paths the credential grant ``env`` materialised."""
        return ()

    def thinking_env(self, budget_tokens: int) -> dict[str, str]:
        """Environment asking the assistant to surface its reasoning."""
        return {}

    def cache_env(
        self, node: Any, pipeline_config: Any, engine_default: Any = None
    ) -> dict[str, str]:
        """Prompt-caching environment for an agent node."""
        return {}

    def agent_router_cache_env(
        self, node: Any, pipeline_config: Any, engine_default: Any = None
    ) -> dict[str, str]:
        """Prompt-caching environment for an agent_router node."""
        return {}


@dataclass(frozen=True)
class TurnRequest:
    """One assistant turn for an in-process backend."""

    prompt: str
    model_id: str | None
    predecessor_session_id: str | None
    context: Any
    node_id: str
    interactive: bool


@dataclass(frozen=True)
class TurnResult:
    """Outcome of one in-process turn."""

    output: str
    session_id: str | None = None


class TurnSink(Protocol):
    """Where an in-process backend reports incremental output and usage."""

    def emit_chunk(self, kind: str, text: str) -> None: ...

    def record_usage(self, usage: Any) -> None: ...


class _RunnerTurnSink:
    """Routes a turn's chunks and usage through the runner's persistence services."""

    def __init__(self, inv: _NodeInvocation) -> None:
        self._inv = inv

    def emit_chunk(self, kind: str, text: str) -> None:
        inv = self._inv
        if inv.run_id is None or inv.node_run_id is None:
            return
        from .. import runner
        from ..identity import IdentityStore

        chunk_sink = (
            runner._ChunkSink(IdentityStore(inv.db_path), inv.run_id, inv.node_run_id)
            if inv.db_path is not None
            else None
        )
        runner._emit_and_persist(
            text, getattr(inv, "registry", None), chunk_sink, inv.run_id, inv.node_run_id, kind
        )

    def record_usage(self, usage: Any) -> None:
        from .. import runner

        inv = self._inv
        runner._record_node_run_usage(
            inv.db_path,
            inv.run_id,
            inv.node.id,
            inv.node_run_id,
            usage,
            invocation_kind=inv.invocation_kind,
        )


class InProcessBackend(AssistantBackend):
    """Base for SDK-style backends: implement :meth:`run_turn` only."""

    capabilities = BackendCapabilities(execution="in_process")

    @abstractmethod
    def run_turn(self, request: TurnRequest, sink: TurnSink) -> TurnResult:
        """Run one assistant turn."""

    def _model_id(self, inv: _NodeInvocation) -> str | None:
        """The concrete model id the node's logical model resolves to on this backend."""
        from .. import runner as _runner

        return self.resolve_model_id(
            _runner._resolve_model(inv.node, inv.pipeline_config), inv.model_mapping
        )

    def _turn(self, inv: _NodeInvocation, prompt: str) -> TurnResult:
        request = TurnRequest(
            prompt=prompt,
            model_id=self._model_id(inv),
            predecessor_session_id=inv.predecessor_session_id,
            context=inv.node.context,
            node_id=inv.node.id,
            interactive=bool(getattr(inv.node, "interactive", False)),
        )
        return self.run_turn(request, _RunnerTurnSink(inv))

    @staticmethod
    def _prompt(inv: _NodeInvocation) -> str:
        return inv.assemble_prompt() if inv.assemble_prompt is not None else ""

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        result = self._turn(inv, self._prompt(inv))
        return result.output, result.session_id

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        result = self._turn(inv, self._prompt(inv))
        return parse_branch_key(result.output, inv.branch_keys)
