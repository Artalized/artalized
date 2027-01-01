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

import asyncio
import contextlib
import dataclasses
import json
import os
import re
import shlex
import shutil
import sqlite3
import sys
import tempfile
import threading
import uuid
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path

from . import command_node_shim, engine_tools_relay, git_signing
from .agent_mcp_segments import compose_bundle_context
from .assistant_backends import (
    AgentInvocation,
    AgentRouterInvocation,
    AssistantBackend,
    resolve_backend_for_execution,
)
from .assistant_backends.claude_code import (  # noqa: F401  (re-exported for callers and tests)
    _AGENT_CREDENTIAL_ENV_GRANTS,
    _CACHE_TTL_ENV_VAR,
    _CLAUDE_CONFIG_DIR_ENV_VAR,
    _CLAUDE_TRUST_ACCEPTED_KEY,
    _CLAUDE_TRUST_CONFIG_FILENAME,
    _CLAUDE_TRUST_PROJECTS_KEY,
    _ENGINE_MCP_ALLOWED_TOOLS,
    _INTERACTIVE_AGENT_DIRECTIVE,
    _OAUTH_SESSION_SCRATCH_SUBDIR,
    _SUBAGENT_CACHE_TTL_ENV_VAR,
    _cache_ttl_env,
    _claude_trust_record,
    _extract_reported_cost,
    _extract_served_model,
    _extract_session_id,
    _extract_stream_json_session_id,
    _host_claude_config_dir,
    _is_human_input_tool,
    _parse_completed_output_usage,
    _parse_json_result_envelope,
    _parse_model_usage_dict,
    _parse_usage_block,
    _prompt_caching_env,
    _render_stream_json_event,
    _resolve_node_usage,
    _run_streaming_agent,
    _stream_agent_json,
)
from .binding import (
    BindingValidationError,
    load_contract,
    mock_workflow_path,
    parse_pack_workflow,
)
from .branch_cancellation import cancel_aware_sleep, raise_if_cancelled
from .cache_lapse import CacheLapse
from .claude_login_trust import pack_needs_login_grant
from .config_root import CONFIG_ROOT_ENV_VAR, config_root, default_config_root, is_external
from .contract import (
    node_directory,
)
from .credential_sources import CredentialSource, lookup_credential_source
from .ended_agent_calls import (
    end_cause_of_exit_without_result,
    forget_live_agent_call,
    register_live_agent_call,
)
from .engine_config import (
    SANDBOX_OAUTH_SESSION_DENIED,
    SANDBOX_OAUTH_SESSION_ENV_VAR,
    SANDBOX_OAUTH_SESSION_GRANTED,
    load_sandbox_settings,
)
from .engine_tools_host import EngineToolsHost
from .exercise_broker import SOCKET_ENV_VAR, BrokerSetupError, ExerciseBroker
from .gate_recommendation import check_recommended
from .generated_pack_dispatch import (
    GeneratedRuntimePathChanged,
    check_generated_runtime_paths,
)
from .git_identity import GIT_CONFIG_SYSTEM_VAR, owner_git_identity, write_identity_config
from .git_origin_access import (
    GitOriginAccessAdditions,
    OriginAccessError,
    apply_git_origin_access,
)
from .identity import IdentityStore, NodeRunStatus
from .ids import new_node_run_id, new_run_id
from .invocation_evidence import InvocationEvidence
from .invocation_transcript import transcript_record
from .models import (
    CacheTtl,
    ContextMode,
    InvokeConfig,
    NodeType,
    OutputDelivery,
    PipelineConfig,
    PipelineNode,
    ScriptInterpreter,
    ScriptOutputsConfig,
    WatchCondition,
    storage_key,
)
from .node_capabilities import (
    NODE_EXECUTABLE_ALLOWLIST,
    CapabilityPolicy,
    ConveyedCapabilities,
    HostCredentialResolver,
    NodeCapabilities,
    convey,
    load_capability_policy,
)
from .node_support import (
    NodeExecutionError,
    NodeUsage,
    held_condition_note,
    interpolated_input_blocks,
    output_key_lines,
    read_node_bundle_text,
    resolve_declared_output_schema,
)
from .offered_context import OfferedContext
from .output_schema import (
    INTERACTION_NOT_NEEDED_OUTPUT,
    OutputField,
    render_final_message_block,
)
from .pack_capability_grants import (
    GENERATED_EXECUTABLES_CAPABILITY,
    GIT_SIGNING_CAPABILITY,
    NO_PACK,
    OAUTH_SESSION_CAPABILITY,
    pack_holds_capability,
    pack_holds_exact_capability,
)
from .pack_resolution import (
    pack_of_pipeline_path,
    pack_read_grants,
    platform_pack_source,
    resolve_pack_address,
    resolve_pack_root,
    resolve_prompt_file,
    split_pack_address,
)
from .patched_assets import (
    PatchedCopyRefused,
    ShadowPackRootUnavailable,
    node_patched_copy_overlay,
    overlay_own_file_path,
    overlay_pack_root,
    overlay_read_grants,
    overlay_script_path,
    patched_copy_run_id,
)
from .replay_snapshot import capture_parts
from .repository_binding import (
    link_owner_links_into_worktree,
    mirror_owner_links_into_home,
    node_repository_access,
    owner_link_binds,
    repository_binds,
)
from .repository_types import OwnerLink, RepositoryAccess, RepositoryGrant
from .retry_when_steering import (
    apply_forced_retry_when_value,
    apply_forced_when_value,
    primary_edge_condition,
)
from .sandbox import (
    HumanWaitProbe,
    SandboxError,
    SandboxLimitExceeded,
    SandboxLimits,
    SandboxPolicy,
    SandboxUnsupportedExecutableError,
    WallClockBudget,
    classify_limit_failure,
    describe_setup_failure,
    exit_code_of,
    guard_wall_clock,
    run_extension,
    shows_address_space_breach,
    spawn_extension,
)
from .scratch_root import default_scratch_root, prepare_scratch_root
from .single_shot_routing import (
    SERVED_BY_CLAUDE_CODE_FALLBACK,
    SingleShotRoute,
    resolve_single_shot_route,
)
from .state import _BUSY_TIMEOUT_SECONDS, SQLiteStateStore, encode_variable_entry
from .step_writable_file import replace_file
from .stream import OutputChunk, StreamRegistry
from .timestamps import now_iso8601
from .tool_folders import missing_tool_hint, warn_on_stderr, with_approved_tool_folders
from .usage_scope import SCOPE_OWN, ScopedUsage, split_session_usage

_MCP_SERVER_COMMAND = "artalized-mcp-server"

# Environment variable through which a genuinely-executed `script` node receives
# its fully-resolved `additional_context`. stdin stays reserved for the upstream
# node output (`upstream_input`), so an executed script can read its declared
# context and its piped upstream input independently within the same run. The
# name is the stable, documented delivery channel: when a script node declares
# no `additional_context`, this variable is never injected and execution is
# byte-for-byte unchanged.
ADDITIONAL_CONTEXT_ENV_VAR = "ARTALIZED_ADDITIONAL_CONTEXT"

# Environment variable through which a `script` node addressed inside a pack's
# namespace (`.artalized/packs/<pack>/...`) learns its own pack's resolved root
# directory: the workspace's installed copy when the pack was installed there,
# otherwise the platform's first-party pack source. A generated wrapper's *own*
# body can reach a sibling file it vendors (e.g. a shared helper script) through
# this variable instead of baking in a literal `.artalized/packs/<pack>/...`
# path -- that literal only exists for a workspace-installed pack and breaks a
# first-party pack's no-copy execution mode, because the wrapper runs as a
# subprocess and its own internal reference is plain shell text evaluated
# relative to the caller's cwd, never rebased through `resolve_pack_address`
# the way the node's own top-level `script:` address is (bug-019). Absent when
# `script:` does not address a pack file at all.
PACK_ROOT_ENV_VAR = "ARTALIZED_PACK_ROOT"

# The registered project root -- the directory owning `.artalized/` and, for a
# project that uses one, `.venv/`. Set unconditionally on every script
# node's subprocess, unlike `PACK_ROOT_ENV_VAR` above: `exec_cwd` is the
# caller's own worktree, which for a linked worktree is *not* this directory
# (every worktree but the main checkout has an empty `.venv` stub), so a
# script that needs to find the project's real `.venv` (e.g. to invoke a CLI
# installed there) cannot get it from its own cwd and needs a stable anchor
# that does not depend on which worktree the node happens to run from
# (bug-022).
WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"

#: Run and node identity, injected into every node execution -- agent, MCP and
#: script alike -- so extension code can scope per-run state without inventing
#: its own key. Named constants rather than repeated literals because the
#: agent spawn path and the script path must agree on the spelling.
RUN_ID_ENV_VAR = "ARTALIZED_RUN_ID"
NODE_ID_ENV_VAR = "ARTALIZED_NODE_ID"
# The run whose bounded-retry budget this run spends, handed to script nodes: a script that
# keeps a record per retry loop keys it on this id, because a continuation is a new run id
# that may go on spending the budget of the run it continues.
RETRY_BUDGET_RUN_ID_ENV_VAR = "ARTALIZED_RETRY_BUDGET_RUN_ID"
# Comma-separated engine tool names the artalized MCP server keeps loaded on
# the agent's first turn (REQ-PIPELINE-115); every other tool it lists is
# marked deferred. Absent or empty means the server marks nothing.
ALWAYS_LOAD_TOOLS_ENV_VAR = "ARTALIZED_ALWAYS_LOAD_TOOLS"

# Sentinel `ai_tool` value that triggers built-in, no-subprocess stubs for
# workflow + agent_router nodes. Lets unit tests validate API registration, scheduler,
# and HITL scan behaviour without requiring an installed AI CLI or API
# credentials. Workflow nodes return empty output; agent_router nodes deterministically
# choose the first declared branch_key.
_NOOP_AI_TOOL = "noop"

# The artalized-mock-agent CLI: a deterministic, YAML-driven AI tool
# replacement that reads scenario files, streams simulated thinking output,
# evaluates branches against input content, and executes real MCP tool calls.
_MOCK_AGENT_AI_TOOL = "artalized-mock-agent"

# Sentinel `ai_tool` value selecting the in-process `scripted` stub used by the
# engine-runtime e2e test harness (`pipeline/tests/e2e/`). Like `noop`, it runs
# no subprocess; unlike `noop`, it returns caller-supplied, per-node outputs and
# agent_router routes so a whole pipeline can be driven deterministically through the
# real engine/runner/binding path with no monkeypatching. Fixtures are held in
# an in-process registry (see `ScriptedFixture` / `register_scripted_fixture`),
# keyed by (pipeline_id, node_id) — never a shipped or demo construct.
_SCRIPTED_AI_TOOL = "scripted"


def records_sessions(ai_tool: str) -> bool:
    """Whether ``ai_tool`` runs a real session that records a resumable id."""
    return resolve_backend_for_execution(ai_tool).capabilities.records_sessions


# Prefix marking an output chunk that carries the agent's extended-thinking
# (reasoning) content rather than its answer text or tool activity. The run
# monitor's thread view detects this prefix to render reasoning as a distinct,
# visually-separated segment (the first-party client mirrors this constant in its
# node_thread_controller.dart).
_THINKING_CHUNK_PREFIX = "[thinking] "


# Context modes whose node starts from an earlier node's recorded session.
_SESSION_CONTINUING_MODES = (ContextMode.SHARED, ContextMode.FORK)


def _resolve_cache_ttl(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    engine_default: CacheTtl | None = None,
) -> CacheTtl | None:
    """Return the effective prompt-cache TTL for ``node``.

    Mirrors ``engine.effective_cache_ttl`` without importing ``engine``
    (which itself imports this module, so the reverse import would be
    circular): a node's own ``cache_ttl`` wins when declared, then the
    pipeline-level default, then the engine-wide default
    (``EngineConfig.default_cache_ttl``, REQ-EXTENSION-049, built-in ``5m``).
    ``None`` only when the engine default is disabled
    (``ARTALIZED_DEFAULT_CACHE_TTL=none``) and nothing else declares one.
    """
    if node.cache_ttl is not None:
        return node.cache_ttl
    if pipeline_config.cache_ttl is not None:
        return pipeline_config.cache_ttl
    return engine_default


def _resolve_model(node: PipelineNode, pipeline_config: PipelineConfig) -> str | None:
    """Return the logical model tier for ``node`` (REQ-PIPELINE-095 AC-005/AC-006).

    Delegates to ``engine.effective_model`` with a local import because
    ``engine`` imports this module.
    """
    from .engine import effective_model

    return effective_model(node, pipeline_config)


# In-process registry of `scripted` ai_tool fixtures, keyed by pipeline_id.
# Populated by the e2e harness before `run_pipeline` and cleared afterwards.
# The runner reads it from the `scripted` branches of `execute_agent_node` /
# `execute_agent_router_node`. Process-local by design: the only consumers are the
# in-process Python e2e tests (resolved OQ: inline-only fixtures, no on-disk
# format), and `scripted` is never selected by a shipped or demo pipeline.
_SCRIPTED_FIXTURES: "dict[str, ScriptedFixture]" = {}


class ScriptedFixture:
    """Per-pipeline fixture driving the `scripted` ai_tool.

    Holds the deterministic answers the `scripted` ai_tool returns when the
    engine executes a pipeline under test:

    - ``agent_outputs`` maps a node id to the string the agent node emits, or
      (REQ-PIPELINE-033 AC-009) to a *list* of strings consumed one per
      successive invocation of that node id -- e.g. to script a first
      schema-invalid output followed by a corrected one, exercising the
      AC-008 retry loop through the real runner dispatch rather than
      stubbing ``execute_node`` directly.
    - ``agent_router_routes`` maps an agent_router node id to the branch key it chooses.

    A node absent from the relevant map is an authoring error in the test;
    the runner raises :class:`NodeExecutionError` rather than guessing, so an
    unmapped node or a route that is not a declared branch key fails loudly.
    """

    def __init__(
        self,
        agent_outputs: "dict[str, str | list[str]] | None" = None,
        agent_router_routes: "dict[str, str] | None" = None,
    ) -> None:
        self.agent_outputs: dict[str, str | list[str]] = dict(agent_outputs or {})
        self.agent_router_routes: dict[str, str] = dict(agent_router_routes or {})
        self._agent_call_counts: dict[str, int] = {}

    def agent_output(self, node_id: str) -> str:
        """Return the scripted output for an agent node.

        When the fixtured value is a list, returns successive elements on
        successive calls for the same ``node_id`` (REQ-PIPELINE-033 AC-009's
        retry-recovery scenario); a plain string is returned unchanged on
        every call (the pre-existing single-output behavior).

        Raises:
            NodeExecutionError: When ``node_id`` has no scripted output, or a
                list fixture is exhausted (invoked more times than it has
                entries) -- both surface the gap instead of silently
                returning empty text.
        """
        if node_id not in self.agent_outputs:
            raise NodeExecutionError(
                f"scripted ai_tool: no agent output mapped for node '{node_id}'; "
                f"add it to the fixture's agent_outputs"
            )
        value = self.agent_outputs[node_id]
        call_index = self._agent_call_counts.get(node_id, 0)
        self._agent_call_counts[node_id] = call_index + 1

        if not isinstance(value, list):
            return value

        if call_index >= len(value):
            raise NodeExecutionError(
                f"scripted ai_tool: node '{node_id}' invoked {call_index + 1} "
                f"times but only {len(value)} outputs were fixtured"
            )
        return value[call_index]

    def agent_invocation_count(self, node_id: str) -> int:
        """Return how many times `agent_output(node_id)` has been called.

        Used by AC-009 tests to assert a first-attempt-valid output triggers
        zero retries (exactly one invocation).
        """
        return self._agent_call_counts.get(node_id, 0)

    def agent_router_route(self, node_id: str, branch_keys: list[str]) -> str:
        """Return the scripted branch key for an agent_router node.

        Raises:
            NodeExecutionError: When ``node_id`` has no scripted route, or the
                scripted route is not one of the node's declared ``branch_keys``.
        """
        if node_id not in self.agent_router_routes:
            raise NodeExecutionError(
                f"scripted ai_tool: no agent_router route mapped for node '{node_id}'; "
                f"add it to the fixture's agent_router_routes"
            )
        route = self.agent_router_routes[node_id]
        if route not in branch_keys:
            raise NodeExecutionError(
                f"scripted ai_tool: agent_router node '{node_id}' scripted route "
                f"'{route}' is not a declared branch key {branch_keys}"
            )
        return route


def _seed_scripted_agent_output(
    node: PipelineNode,
    output: str,
    variable_scope: str | None,
    db_path: "Path | None",
    storage_key_override: str | None = None,
) -> None:
    """Simulate the MCP's `write_output` calls for the `scripted` ai_tool stub.

    The `scripted` ai_tool (in-process e2e harness fixture) returns a canned
    string with no subprocess and no real MCP server, so it never exercises
    the real `write_output` capture path (REQ-PIPELINE-033 AC-004). When the
    fixture's output happens to be a JSON object (the established e2e
    convention for an agent node declaring typed outputs — see
    the git-optimize engine e2e test in the Artalized/git-ops repository), write each key
    into the variable store under `variable_scope` — the same scope the real
    MCP receives as `ARTALIZED_VARIABLE_SCOPE` — so the engine's
    post-execution typed-output validation still has something to collect. A
    non-object payload (free-form text) is left untouched — untyped agent
    nodes never call `_collect_mcp_written_outputs` anyway.

    No-ops when `variable_scope`/`db_path` are unavailable (the harness always
    supplies both; a bare unit test stubbing `execute_node` directly never
    reaches this function at all).

    `storage_key_override` (REQ-PIPELINE-062 AC-002) mirrors the real MCP
    path's `mcp_node_id`: `None` (every pre-existing call site) uses the
    node's own storage key; a fan-out interior branch invocation passes its
    branch-qualified key instead so two branch instances of the same agent
    node seed distinct scopes.

    Accepted debt (arch-008, non-blocking): this reimplements the same
    encode/type-inference contract as `engine.py::_validate_and_store_outputs`
    and `server/artalized_server/mcp.py::_tool_write_output` -- a third copy, for a
    test-only fixture path. A shared `state.py` helper was considered but not
    extracted now: `engine.py`/`runner.py` share `pipeline/artalized_pipeline/state.py`'s
    `SQLiteStateStore`, while `server/artalized_server/mcp.py` uses the separately
    maintained `server/artalized_server/store.py` copy (the deliberate "two-writer
    convention" for tables shared across the pipeline engine and server, same
    physical DB file, per REQ-PIPELINE-033 AC-010) -- fully unifying all
    three call sites would mean either sharing a module across the two
    components or duplicating the helper into both `state.py` files, either
    of which is a bigger architectural change than this maintainability
    observation warrants on its own.
    """
    if variable_scope is None or db_path is None:
        return
    try:
        parsed = json.loads(output)
    except (json.JSONDecodeError, TypeError):
        return
    if not isinstance(parsed, dict):
        return
    state = SQLiteStateStore(Path(db_path))
    effective_storage_key = (
        storage_key_override if storage_key_override is not None else storage_key(node)
    )
    scope = f"nodes.{effective_storage_key}.output"
    for key, value in parsed.items():
        if value is None:
            # bug-022 / AC-004: mirror server/artalized_server/mcp.py::_tool_write_output's
            # null-rejection rule -- an explicit JSON null is never persisted,
            # identically to a missing value. Skipping (rather than writing
            # the string "null") leaves the key absent so downstream typed-
            # output schema validation sees it as missing, exactly as it
            # would for a real agent whose write_output call was rejected.
            continue
        _name, encoded, value_type = encode_variable_entry(key, value)
        state.set_variable(variable_scope, scope, key, encoded, value_type)


def _scripted_final_message(output: str) -> str:
    """Render a JSON-object scripted output as a final-message structured block.

    A non-object payload (free-form text) is returned untouched, so a fixture
    can still exercise the missing-block failure of a ``final_message`` node.
    """
    try:
        parsed = json.loads(output)
    except (json.JSONDecodeError, TypeError):
        return output
    return render_final_message_block(parsed) if isinstance(parsed, dict) else output


def register_scripted_fixture(pipeline_id: str, fixture: ScriptedFixture) -> None:
    """Register a :class:`ScriptedFixture` for a pipeline run under test.

    Called by the e2e harness before invoking ``run_pipeline``. Overwrites any
    fixture previously registered for the same ``pipeline_id``.
    """
    _SCRIPTED_FIXTURES[pipeline_id] = fixture


def clear_scripted_fixture(pipeline_id: str) -> None:
    """Remove a registered fixture; a no-op when none is registered.

    The harness calls this after the run (in a ``finally``) so fixtures never
    leak between tests.
    """
    _SCRIPTED_FIXTURES.pop(pipeline_id, None)


def _scripted_fixture(pipeline_id: str) -> ScriptedFixture:
    """Return the registered fixture for ``pipeline_id``.

    Raises:
        NodeExecutionError: When no fixture is registered, which means a
            pipeline selected the ``scripted`` ai_tool without the harness
            seeding answers for it.
    """
    fixture = _SCRIPTED_FIXTURES.get(pipeline_id)
    if fixture is None:
        raise NodeExecutionError(
            f"scripted ai_tool selected for pipeline '{pipeline_id}' but no "
            f"fixture is registered; call register_scripted_fixture() first"
        )
    return fixture


# ---------------------------------------------------------------------------
# REQ-PIPELINE-071: Stubbed-run node-body dispatch
# ---------------------------------------------------------------------------
#
# A stubbed run drives the engine's real node dispatch (routing, fan-out,
# merge, activation -- all untouched) while replacing every ``script``,
# ``agent`` and ``agent_router`` node BODY with its
# declared outputs. This is a process-global switch, not a per-pipeline_id
# registry like `ScriptedFixture` above: a stubbed run of a pipeline
# containing a ``pipeline:`` node must recurse into the real
# `run_pipeline` call for the nested pipeline (REQ-PIPELINE-030), and that
# recursive call reaches `_dispatch_node` again on the SAME call stack --
# a global switch is naturally inherited by the recursion with no extra
# plumbing, whereas a pipeline_id-keyed registry would require threading a
# new parameter through `_execute_nested_pipeline` and every intermediate
# call site. Only one stubbed run drives at a time in a given process (the
# stub-run driver executes one path fully before starting the next), so the
# lack of pipeline_id keying is safe.


@dataclass
class StubRunConfig:
    """Per-run configuration for one REQ-PIPELINE-071 stubbed-run path.

    ``branch_overrides`` maps a node's short id to the specific raw value
    this path forces that node's dispatch to return, interpreted per node
    type:

    - ``agent_router``: must be one of the node's declared branch keys.
    - ``script`` with ``outputs_config`` (routing):
      must be one of the declared output channels.
    - any node with no declared routing and no typed output schema (a plain
      producer): used verbatim as the node's raw ``output`` text -- this is
      how a path forces a dynamic fan-out's declared-arity item count (the
      fan-out reads its upstream producer's plain output, newline-split), by
      overriding that upstream node rather than the fan-out itself, which
      has no body of its own to stub.

    A node absent from this map fires its structural default: the first
    declared branch key, the ``outputs_config.default`` (or its first
    declared map value), or a generated placeholder string -- this is what
    "every other decision node stays at its default" means in the
    decision-coverage design (see ``stub_paths.py``): one path forces
    exactly one decision, not a combinatorial cross-product of all of them.

    ``mock_bound_skills`` maps an ``agent`` node's short id to the
    ``(skill, pack)`` pair the pipeline's own "mock" binding profile
    resolves it to -- computed once by the stub-run driver independently of
    whatever ``binding_profile`` this run actually uses (REQ-PIPELINE-071
    AC-002 requires stub mode be independent of ``binding_profile``; AC-005
    requires a shipped mock workflow to actually execute). Empty when the
    pipeline declares no "mock" binding profile at all. A node present in
    both ``branch_overrides`` and ``mock_bound_skills`` uses the override
    (the path driver forced this node's value for a reason -- e.g. to size
    a downstream dynamic fan-out -- and that intent outranks running the
    scripted mock scenario).

    ``mock_bound_pipeline_id`` names the pipeline ``mock_bound_skills`` was
    resolved for. A pipeline it calls is a different pipeline whose node ids
    are its own, so a callee node that merely shares a short id with a node of
    that pipeline (two generated pipelines each have a ``body`` node) gets no
    scripted mock from the map and synthesises placeholders from its own output
    schema. ``None`` applies the map to every pipeline of the run.
    """

    branch_overrides: dict[str, str] = field(default_factory=dict)
    mock_bound_skills: dict[str, tuple[str, "str | None"]] = field(default_factory=dict)
    mock_bound_pipeline_id: str | None = None


# Process-global active stub-run configuration, or ``None`` when no stubbed
# run is in progress (the ordinary real-dispatch path below runs unchanged).
_STUB_RUN: "StubRunConfig | None" = None


def enable_stub_run(config: StubRunConfig) -> None:
    """Activate stub dispatch for every `run_pipeline` call until disabled.

    Called by the stub-run driver (`stub_run.py`) immediately before each
    per-path `run_pipeline` invocation.
    """
    global _STUB_RUN
    _STUB_RUN = config


def disable_stub_run() -> None:
    """Deactivate stub dispatch; a no-op when none is active.

    The driver calls this in a ``finally`` so a stub run never leaks into an
    unrelated later real run within the same process.
    """
    global _STUB_RUN
    _STUB_RUN = None


def stub_run_active() -> bool:
    """True while a REQ-PIPELINE-071 stubbed run is driving node dispatch."""
    return _STUB_RUN is not None


def stub_run_branch_override(node_id: str) -> str | None:
    """This path's forced dispatch override for ``node_id``, or ``None``.

    Used outside the per-node-type dispatch switch in ``_stub_dispatch_node``
    -- specifically by ``engine.py::_execute_nested_pipeline``
    (REQ-EXTENSION-026), which steers a ``pipeline``-type node's own bounded
    ``retry:`` decision after its nested sub-run completes, mirroring
    ``apply_forced_retry_when_value``'s effect for a schema-carrying
    ``script``/``agent`` retry node. Returns ``None`` both when no stub run
    is active and when this path forces no override for this node.
    """
    if _STUB_RUN is None:
        return None
    return _STUB_RUN.branch_overrides.get(node_id)


def synthesize_stub_value(field_spec: OutputField, key: str) -> object:
    """Return a deterministic, schema-conforming placeholder for one output field.

    Values are stable across runs (no randomness, no timestamps) so two
    stubbed runs of the same path produce byte-identical coverage evidence,
    and distinguishable per key (the key is embedded in scalar placeholders)
    so a captured mismatch names which field it came from.
    """
    if field_spec.type == "string":
        return f"stub:{key}"
    if field_spec.type == "number":
        return 0
    if field_spec.type == "boolean":
        return True
    if field_spec.type == "enum":
        return field_spec.values[0] if field_spec.values else f"stub:{key}"
    if field_spec.type == "object":
        return {}
    if field_spec.type == "list":
        # One element, not none: a dynamic fan-out iterates a list output it
        # names, and an empty list refuses to fan out at all -- so an empty
        # placeholder would make every stubbed path through such a fan-out
        # fail, where a real producer yields at least one item.
        return [f"stub:{key}"]
    return f"stub:{key}"


def _synthesize_stub_outputs(
    node: PipelineNode, schema: dict[str, OutputField]
) -> dict[str, object]:
    """Return the stub placeholder for every output key of ``node``.

    A producer that declares ``produces.decision_form`` has its row-list key
    synthesized as one form-valid row rather than the generic list placeholder,
    so the node-exit form validation passes on a stubbed run unchanged.
    """
    synthesized = {key: synthesize_stub_value(spec, key) for key, spec in schema.items()}
    form = node.output_contract.decision_form
    if form is not None and form.rows in synthesized:
        row: dict[str, object] = {
            form.label: f"stub:{form.label}",
            form.context: f"stub:{form.context}",
        }
        row[form.choice_key] = form.choices[0]
        for text_field in form.text_fields:
            row[text_field] = ""
        synthesized[form.rows] = [row]
    return synthesized


def _stub_resolve_output_schema(node: PipelineNode, workspace_root: Path) -> dict[str, OutputField]:
    """Return a node's effective typed output schema for stub synthesis.

    Mirrors ``engine.py::_resolve_node_output_schema`` exactly (accepted
    debt: `engine.py` imports from this module, so the reverse import here
    would be circular -- duplicated rather than shared, matching the
    existing arch-008 precedent in this file for the same reason). A change
    to the real resolution rule must be mirrored here by hand.
    """
    if node.type == NodeType.AGENT:
        if node.contract:
            try:
                return load_contract(workspace_root, node.contract).output
            except BindingValidationError:
                return {}
        return dict(node.output_schema)
    if node.type == NodeType.SCRIPT:
        return dict(node.output_schema)
    return {}


#: ``output_sink`` key under which a routing script node hands the engine the JSON
#: payload of the typed outputs it returns beside its routed channel (REQ-PIPELINE-126).
TYPED_OUTPUT_SINK_KEY = "typed_output"


def _stub_routed_channel(node: PipelineNode, stub: StubRunConfig) -> str:
    """Pick the output channel a stubbed routing node fires on.

    Raises when an override names a channel the node never declared -- a
    path-enumeration bug should fail loudly here, not silently mis-route.
    """
    cfg = node.outputs_config
    assert cfg is not None
    declared_channels = set(cfg.map.values())
    if cfg.default:
        declared_channels.add(cfg.default)
    default_channel = cfg.default if cfg.default else next(iter(cfg.map.values()))
    chosen = stub.branch_overrides.get(node.id, default_channel)
    if chosen not in declared_channels:
        raise NodeExecutionError(
            f"stub dispatch: node '{node.id}' override channel '{chosen}' is "
            f"not one of its declared output channels {sorted(declared_channels)}"
        )
    return chosen


def _stub_dispatch_node(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    workspace_root: Path,
    pipeline_id: str,
    *,
    branch_keys: list[str] | None,
    run_id: str | None,
    node_run_id: str | None,
    registry: StreamRegistry | None,
    upstream_input: str | None,
    db_path: Path | None,
    exec_root: Path | None,
    variable_scope: str | None,
    mcp_node_id: str | None,
    output_sink: dict[str, str] | None = None,
    resolved_inputs: dict[str, str] | None = None,
) -> tuple[str, str | None]:
    """Replace ``node``'s real body with its declared outputs (REQ-PIPELINE-071).

    Dispatched from `_dispatch_node` instead of the real per-type executors
    whenever a stub run is active. Performs no LLM call, no script
    subprocess, and no filesystem or network side effect for the default
    (synthesis) path; the one deliberate exception is an ``agent`` node this
    path's ``mock_bound_skills`` names, which is executed for real via the
    same `_execute_mock_agent` a live ``mock`` binding profile would use, so
    a shipped mock workflow that cannot run is a failure of this rig rather
    than a silent pass (AC-005).

    Returns exactly the ``(output, session_id)`` contract the real executors
    return, so every caller downstream of `execute_node` (typed-output
    validation, activation, routing) runs completely unmodified.
    """
    assert _STUB_RUN is not None
    stub = _STUB_RUN
    effective_variable_scope = (
        variable_scope
        if variable_scope is not None
        else (run_id if run_id is not None else pipeline_id)
    )

    if node.type == NodeType.AGENT_ROUTER:
        keys = branch_keys or []
        if not keys:
            raise NodeExecutionError(
                f"stub dispatch: agent_router node '{node.id}' has no declared branch keys to choose from"
            )
        chosen = stub.branch_overrides.get(node.id, keys[0])
        if chosen not in keys:
            raise NodeExecutionError(
                f"stub dispatch: agent_router node '{node.id}' override '{chosen}' is "
                f"not one of its declared branch keys {keys}"
            )
        return chosen, None

    if node.type == NodeType.SCRIPT:
        if node.outputs_config is not None:
            routed_schema = _stub_resolve_output_schema(node, workspace_root)
            if routed_schema and output_sink is not None:
                output_sink[TYPED_OUTPUT_SINK_KEY] = json.dumps(
                    {key: synthesize_stub_value(spec, key) for key, spec in routed_schema.items()}
                )
            return _stub_routed_channel(node, stub), None
        schema = _stub_resolve_output_schema(node, workspace_root)
        if schema:
            synthesized = _synthesize_stub_outputs(node, schema)
            override = stub.branch_overrides.get(node.id)
            if override is not None:
                if node.retry is not None:
                    apply_forced_retry_when_value(node.retry, override, synthesized, schema)
                else:
                    # A typed script feeding a deterministic edge condition (an
                    # outcome selector, a generated join's choice) is forced
                    # along that condition's true/false labels; without this
                    # both labels synthesized the same value and the forced
                    # path was never actually taken.
                    primary = primary_edge_condition(pipeline_config, node.id)
                    if primary is not None:
                        apply_forced_when_value(primary, override, synthesized, schema)
            return json.dumps(synthesized), None
        # Plain (untyped) producer: an explicit override is used verbatim --
        # this is how a path sizes a downstream dynamic fan-out's arity
        # (the fan-out reads this node's plain output, newline-split).
        return stub.branch_overrides.get(node.id, f"[stub] {node.id}"), None

    if node.type == NodeType.AGENT:
        # REQ-EXTENSION-026: a node-level `retry:` block turns this same
        # node into its own conditional-edge producer too (its `when`
        # expression reads this node's own typed output), so a schema-
        # carrying retry-declaring agent node can be forced along FOUR
        # aliased path labels (`stub_paths.py::_decision_points`'s
        # "retry-taken"/"retry-exhausted" plus the conditional-edge
        # true/false pair) that all really name the SAME underlying
        # decision: does `retry.when`'s key satisfy its comparison.
        # Honouring any of them as a raw verbatim override (the plain-
        # producer branch further below) would skip this node's own
        # required-output validation entirely, so instead this node's own
        # synthesized schema value for `retry.when`'s key is steered to
        # satisfy or violate the comparison -- `apply_forced_retry_when_value`
        # is the single place that decides which. Every other schema key
        # still gets its ordinary placeholder.
        override = stub.branch_overrides.get(node.id)
        # A typed agent that only feeds a deterministic edge condition
        # (`runtime_gate`) is steered through schema synthesis like a retry
        # node: a verbatim override would carry none of its required outputs.
        primary_condition = primary_edge_condition(pipeline_config, node.id)
        steer_edge_conditions = (
            override is not None
            and node.retry is None
            and primary_condition is not None
            and bool(_stub_resolve_output_schema(node, workspace_root))
        )
        if override is not None and node.retry is None and not steer_edge_conditions:
            return override, None
        # An interactive node's mock scenario may call the `human_input` MCP
        # tool, which blocks waiting for a live responder -- a stubbed run
        # has none (unlike the e2e harness's ScriptedHitlResolver), so
        # driving it for real here would hang the run indefinitely rather
        # than fail loudly. Falls through to placeholder synthesis instead,
        # which is always non-blocking.
        mock_applies = stub.mock_bound_pipeline_id in (None, pipeline_config.id)
        mock_ref = (
            stub.mock_bound_skills.get(node.id) if mock_applies and not node.interactive else None
        )
        # A retry-declaring node with a forced label bypasses the scripted
        # mock: the mock scenario's own branching (if any) has no notion of
        # this path's forced retry/condition outcome, so only steered schema
        # synthesis (below) can make the dispatch match what was forced.
        if (
            mock_ref is not None
            and not (node.retry is not None and override is not None)
            and not steer_edge_conditions
        ):
            mock_skill, mock_pack = mock_ref
            mock_node = replace(node, skill=mock_skill, pack=mock_pack)
            return _execute_mock_agent(
                node=mock_node,
                pipeline_id=pipeline_id,
                workspace_root=exec_root if exec_root is not None else workspace_root,
                upstream_input=upstream_input,
                node_run_id=node_run_id,
                db_path=db_path,
                streaming=pipeline_config.streaming,
                run_id=run_id,
                registry=registry,
                variable_scope=effective_variable_scope,
                mcp_node_id=mcp_node_id,
                named_inputs=resolved_inputs,
            )
        schema = _stub_resolve_output_schema(node, workspace_root)
        if schema:
            synthesized = _synthesize_stub_outputs(node, schema)
            if node.retry is not None and override is not None:
                apply_forced_retry_when_value(node.retry, override, synthesized, schema)
            if steer_edge_conditions and primary_condition is not None and override is not None:
                # One value decides every condition over this key, so only the
                # primary one is steered (see `primary_edge_condition`).
                apply_forced_when_value(primary_condition, override, synthesized, schema)
            if node.output_delivery == OutputDelivery.FINAL_MESSAGE:
                # REQ-PIPELINE-116: a final-message node's outputs travel in its
                # final message, so the stub returns the structured block rather
                # than seeding write_output rows.
                return render_final_message_block(synthesized), None
            _seed_scripted_agent_output(
                node,
                json.dumps(synthesized),
                effective_variable_scope,
                db_path,
                storage_key_override=mcp_node_id,
            )
        return f"[stub] {node.id}", None

    if node.type == NodeType.WATCH:
        return execute_watch_node(node)

    raise NodeExecutionError(
        f"stub dispatch: node '{node.id}' has unsupported type {node.type} for "
        f"a REQ-PIPELINE-071 stubbed run"
    )


def _resolve_mock_agent_exe() -> str:
    """Resolve the artalized-mock-agent binary using a multi-step fallback.

    Mirrors the artalized executable resolution in server/artalized_server/__main__.py.
    Checks the current venv bin directory first, then the sibling mock package
    venv, then delegates to PATH via shutil.which.
    """
    bin_dir = Path(sys.executable).parent
    sibling = bin_dir / _MOCK_AGENT_AI_TOOL
    if sibling.is_file():
        return str(sibling)
    pkg_root = Path(__file__).parent.parent  # pipeline/artalized_pipeline/runner.py -> pipeline/
    mock_venv_bin = pkg_root / ".." / "mock" / ".venv" / "bin" / _MOCK_AGENT_AI_TOOL
    if mock_venv_bin.is_file():
        return str(mock_venv_bin.resolve())
    resolved = shutil.which(_MOCK_AGENT_AI_TOOL)
    return resolved if resolved is not None else _MOCK_AGENT_AI_TOOL


def _resolve_mcp_server_exe() -> str:
    """Resolve the artalized-mcp-server binary using the same fallback as the mock-agent lookup.

    The unified dev venv launches the server via an absolute Python interpreter
    path with no PATH hack, so a bare command name is not resolvable by
    ``subprocess.Popen`` in any downstream process that inherits that
    environment (e.g. artalized-mock-agent spawning the MCP server as its own
    child). Checks the current venv bin directory first, then delegates to
    PATH via shutil.which.
    """
    bin_dir = Path(sys.executable).parent
    sibling = bin_dir / _MCP_SERVER_COMMAND
    if sibling.is_file():
        return str(sibling)
    resolved = shutil.which(_MCP_SERVER_COMMAND)
    return resolved if resolved is not None else _MCP_SERVER_COMMAND


# Default SQLite state DB path used when no override is supplied.
# Matches the path used by the Artalized server and demo scripts.
_DEFAULT_DB: Path = Path.home() / ".artalized" / "state.db"

# Public alias: engine.py's `run_pipeline` (REQ-PIPELINE-051) needs the same
# default to resolve `hitl_db_path` for a review node's HITL pause when the
# caller passes ``None``, without duplicating the literal path.
DEFAULT_HITL_DB_PATH: Path = _DEFAULT_DB

# Dialog-channel polling interval (seconds) (AC-002). A genuine human-response
# wait stays unbounded by design (PRD "Human-in-the-Loop by Design") and ends
# only via resolution or explicit run cancellation — never an elapsed-time
# deadline. Cancellation is delivered by the caller cancelling the monitor task
# (see `_run_interactive_script`), which interrupts the poll loop's `await`
# cleanly.
#
# An extension's *running* time may be bounded (a configured wall-clock limit), and
# the two are reconciled rather than traded off: the time a node spends parked
# on a human is credited back to its budget, so the ceiling bounds execution
# without ever putting a deadline on a person. See `WallClockBudget`,
# `_credit_human_wait_time`, and `_handle_dialog_pause`.
_DIALOG_POLL_INTERVAL: float = 0.1
_DIALOG_ITEM_POLL_INTERVAL: float = 2.0

# The text a re-prompt after a refused choice answer starts with. A responder that must not loop on a
# rejected answer (the exercise runner's strict mode) recognizes a re-asked prompt by it.
DIALOG_INVALID_ANSWER_MARKER: str = "(Invalid answer. Please choose one of:"

# How often the wall-clock budget re-reads a node run's status to decide
# whether it is parked on a human. Only the promptness of re-arming the
# deadline depends on this, so a coarse interval keeps the cost negligible.
_HITL_STATUS_POLL_INTERVAL: float = 1.0

# Node-run statuses a dialogue pause cycle must never overwrite: the node run already ended.
_TERMINAL_NODE_RUN_STATUSES: tuple[str, ...] = (
    NodeRunStatus.COMPLETED.value,
    NodeRunStatus.FAILED.value,
    NodeRunStatus.CANCELLED.value,
    NodeRunStatus.SKIPPED.value,
)


_NO_PACK = NO_PACK


def _oauth_session_credential_grant(
    ai_tool: str,
    run_id: "str | None",
    pipeline_id: str,
    db_path: "Path | None",
    workspace_root: Path,
    exec_cwd: Path,
) -> dict[str, str]:
    """Return the scoped OAuth-session env grant for ``ai_tool``, or ``{}``.

    Only a backend declaring ``grants_oauth_session`` (Claude Code) yields a
    grant; see ``assistant_backends.claude_code._claude_oauth_session_env``.
    """
    backend = resolve_backend_for_execution(ai_tool)
    if not backend.capabilities.grants_oauth_session:
        return {}
    return backend.oauth_session_env(run_id, pipeline_id, db_path, workspace_root, exec_cwd)


def _registered_pipeline_id_or_fallback(
    db_path: Path,
    workspace_root: "Path | None",
    pipeline_id: str,
    run_id: "str | None",
) -> str:
    """Resolve the server-registered `pipelines.id` for a run (REQ-SECURITY-008).

    The YAML's own `id` need not equal the registered row, so the pack lookup
    reuses :func:`_resolve_registered_pipeline_id`. Fail-closed: any sqlite
    error (e.g. a db lacking `runs`) falls back to the unresolved id, which
    can only ever be covered by an unqualified grant or its own pack.
    """
    if workspace_root is None:
        return pipeline_id
    try:
        return _resolve_registered_pipeline_id(db_path, workspace_root, pipeline_id, run_id=run_id)
    except sqlite3.Error:
        return pipeline_id


def _executing_pack(
    db_path: "Path | None",
    pipeline_id: str,
    *,
    run_id: "str | None" = None,
    workspace_root: "Path | None" = None,
) -> str:
    """Return the pack the executing pipeline is registered under.

    The one resolution every pack-scoped decision shares (the registered
    ``pipelines`` row, walked to the top-level run), so a name quoted in a
    diagnostic is the name the grant was checked against. Fail-closed: no
    reachable state db, a transient read error, an unregistered pipeline and a
    genuinely no-pack pipeline all read as :data:`_NO_PACK`, which is covered
    only by an unqualified grant -- never by one qualified to some other named
    pack -- so this fallback can never expose more than an unqualified grant
    already does.
    """
    registration = _registered_pipeline(db_path, pipeline_id, run_id, workspace_root)
    return _NO_PACK if registration is None else registration[0]


def _registered_pipeline(
    db_path: "Path | None",
    pipeline_id: str,
    run_id: "str | None",
    workspace_root: "Path | None",
) -> "tuple[str, str] | None":
    """The pack of the executing pipeline's row, or its config path when it names none."""
    # A plain connect would create a database that does not exist yet.
    if db_path is None or not Path(db_path).exists():
        return None
    registered_pipeline_id = _registered_pipeline_id_or_fallback(
        db_path, workspace_root, pipeline_id, run_id
    )
    try:
        conn = sqlite3.connect(str(db_path))
    except sqlite3.Error:
        return None
    try:
        row = conn.execute(
            "SELECT pack FROM pipelines WHERE id = ?", (registered_pipeline_id,)
        ).fetchone()
        if row is None:
            return None
        if row[0]:
            return row[0], ""
        config = conn.execute(
            "SELECT pipeline_config FROM pipelines WHERE id = ?", (registered_pipeline_id,)
        ).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return _NO_PACK, config[0]


def _pack_may_use_claude_login(
    db_path: "Path | None",
    pipeline_id: str,
    *,
    run_id: "str | None" = None,
    workspace_root: "Path | None" = None,
) -> bool:
    """Whether the executing pipeline may use the host's Claude login.

    True when its pack holds the ``oauth_session`` grant, and for code the owner trusts already
    (:mod:`.claude_login_trust`).
    """
    return (
        pack_awaiting_login_grant(
            db_path, pipeline_id, run_id=run_id, workspace_root=workspace_root
        )
        is None
    )


def pack_awaiting_login_grant(
    db_path: "Path | None",
    pipeline_id: str,
    *,
    run_id: "str | None" = None,
    workspace_root: "Path | None" = None,
    step_pack: "str | None" = None,
) -> "str | None":
    """The pack that needs the ``oauth_session`` grant before a step may use the login, or None.

    A grant to the executing pipeline's pack covers the pipelines it calls. Without one, both that
    pack and *step_pack*, the pack of the called pipeline that holds the step, have to be trusted.
    A pipeline whose row cannot be read has the grant or nothing, and answers ``_NO_PACK``.
    """
    registration = _registered_pipeline(db_path, pipeline_id, run_id, workspace_root)
    pack = _NO_PACK if registration is None else registration[0]
    if pack_holds_capability(db_path, pack, OAUTH_SESSION_CAPABILITY):
        return None
    if registration is None or workspace_root is None:
        return pack
    if pack == _NO_PACK:
        # A row without a pack can still name a pack's file.
        address_pack, separator, _ = registration[1].partition(":")
        located = pack_of_pipeline_path(workspace_root, workspace_root / registration[1])
        pack = address_pack if separator else located or _NO_PACK
    for candidate in (pack, step_pack or _NO_PACK):
        if pack_needs_login_grant(workspace_root, candidate, db_path):
            return candidate
    return None


def _pack_capability_granted(
    db_path: "Path | None",
    pipeline_id: str,
    capability: str,
    *,
    run_id: "str | None" = None,
    workspace_root: "Path | None" = None,
) -> bool:
    """Return whether *pipeline_id*'s pack holds *capability* (REQ-SECURITY-004).

    Mirrors :func:`_node_run_awaiting_human`'s raw-``sqlite3`` read style
    (through :func:`_executing_pack`) -- the two-writer convention already used
    elsewhere in this module to read server-owned tables (``node_runs``,
    ``hitl_items``) straight off the shared state-db file without importing
    ``artalized_server``.

    Deny-by-default in every uncertain case, matching AC-002's posture and the
    requirement's own recorded default for ``db_path is None``: no persisted
    state db reachable from this execution, a transient read error, an
    unregistered ``pipeline_id``, and "no matching grant row" all read as
    "not granted." The grant lookup itself fails closed on any sqlite error.
    """
    if db_path is None:
        return False
    pack = _executing_pack(db_path, pipeline_id, run_id=run_id, workspace_root=workspace_root)
    return pack_holds_capability(db_path, pack, capability)


@dataclass(frozen=True)
class _HostCredentialOutcome:
    """What a step's host credential request came to, for the pack that made it.

    Satisfies :class:`~.node_capabilities.HostCredentialResolution`. Without a
    ``value``, ``detail`` says why; ``grant_command`` is set only when the pack
    does not hold the grant, in which case no source was consulted.
    """

    pack: str
    value: "str | None" = field(default=None, repr=False)
    detail: str = ""
    grant_command: str = ""

    def explanation(self) -> str:
        text = f"pack {self.pack or 'none'}: {self.detail}"
        return f"{text}; {self.grant_command}" if self.grant_command else text


def _host_credential_resolvers(
    node_capabilities: "NodeCapabilities | None",
    *,
    db_path: "Path | None",
    pipeline_id: "str | None",
    run_id: "str | None",
    workspace_root: "Path | None",
) -> "dict[str, HostCredentialResolver]":
    """Build the per-step resolvers for the credentials a node declares (REQ-SECURITY-015).

    One resolver per declared credential that has a registered
    :class:`~.credential_sources.CredentialSource`. The executing pack is read
    once here (a nested run follows its top-level run's pack); the grant is
    read, and the host resolved, each time :func:`~.node_capabilities.convey`
    calls the resolver, so nothing is cached across steps. An ungranted pack's
    resolver never consults the source and refuses with the grant command. A
    ``None`` ``pipeline_id`` is ungranted with no pack.
    """
    if node_capabilities is None:
        return {}
    pack = (
        _NO_PACK
        if pipeline_id is None
        else _executing_pack(db_path, pipeline_id, run_id=run_id, workspace_root=workspace_root)
    )
    resolvers: dict[str, HostCredentialResolver] = {}
    for name in node_capabilities.credentials:
        source = lookup_credential_source(name)
        if source is not None:
            resolvers[name] = _host_credential_resolver(source, db_path, pack, pipeline_id)
    return resolvers


def _host_credential_resolver(
    source: "CredentialSource",
    db_path: "Path | None",
    pack: str,
    pipeline_id: "str | None",
) -> "HostCredentialResolver":
    """Return the resolver for one source: granted resolves on the host, ungranted refuses."""

    def resolve() -> _HostCredentialOutcome:
        if pipeline_id is not None and pack_holds_capability(db_path, pack, source.pack_capability):
            resolution = source.resolve(os.environ)
            return _HostCredentialOutcome(
                pack=pack, value=resolution.value, detail=resolution.detail
            )
        grant_command = f"artalized pack grant --capability {source.pack_capability}"
        if pack != _NO_PACK:
            grant_command += f" --pack {shlex.quote(pack)}"
        return _HostCredentialOutcome(
            pack=pack,
            detail=f"the {source.pack_capability} capability is not granted",
            grant_command=grant_command,
        )

    return resolve


def _git_signing_conveyance(
    *,
    db_path: "Path | None",
    pipeline_id: "str | None",
    run_id: "str | None",
    workspace_root: Path,
    exec_cwd: Path,
    scratch_dir: Path,
) -> git_signing.GitSigningConveyance:
    """Return what git signing conveys to a ``script`` or ``agent`` node's sandbox.

    A node of a pack holding the ``git_signing`` grant receives the single
    signing-agent socket and the public key; every other node receives the
    refusal shim that names the grant command (REQ-SECURITY-011). The grant
    never changes the node's network posture. A ``None`` ``pipeline_id`` (a
    direct call without a running pipeline) is ungranted with no pack.
    """
    scratch_dir.mkdir(parents=True, exist_ok=True)
    # Without a sandbox nothing exposes the shim by name, so git must be given its path.
    shim_by_path = not _sandbox_enforced(workspace_root)
    if pipeline_id is None:
        return git_signing.refusal_conveyance(scratch_dir, _NO_PACK, program_by_path=shim_by_path)
    pack = _executing_pack(db_path, pipeline_id, run_id=run_id, workspace_root=workspace_root)
    if pack_holds_capability(db_path, pack, GIT_SIGNING_CAPABILITY):
        return git_signing.granted_conveyance(exec_cwd, scratch_dir, os.environ)
    return git_signing.refusal_conveyance(scratch_dir, pack, program_by_path=shim_by_path)


@dataclass(frozen=True)
class _GitSigningPolicyAdditions:
    """A node's execution inputs after git signing is applied to them."""

    env: dict[str, str]
    executables: dict[str, Path]
    writable_paths: tuple[Path, ...]
    socket_binds: dict[Path, Path]
    file_binds: dict[Path, Path]


# The pipelines/node types whose latest granted conveyance delivered nothing
# (a warning fallback), so a failure diagnostic does not claim the capability.
_git_signing_unconveyed: set[tuple[str, NodeType]] = set()

_UNSCOPED_RUN_DIRECTORY = "unscoped"
# Kept short: the GnuPG agent socket path inside the scratch directory must fit
# a unix socket's 107-byte limit (see ``git_signing._UNIX_SOCKET_PATH_LIMIT``).
_SIGNING_SCRATCH_PREFIX = "gs-"


def _open_git_signing_scratch(resources: contextlib.ExitStack, run_id: "str | None") -> Path:
    """Create a node-private signing scratch directory released with ``resources``."""
    return resources.enter_context(
        _node_tmp_dir(
            run_id or _UNSCOPED_RUN_DIRECTORY, f"{_SIGNING_SCRATCH_PREFIX}{uuid.uuid4().hex[:8]}"
        )
    )


def _record_git_signing_outcome(
    pipeline_id: "str | None", node_type: NodeType, signing: git_signing.GitSigningConveyance
) -> None:
    if pipeline_id is None:
        return
    outcome_key = (pipeline_id, node_type)
    if signing.socket_binds:
        _git_signing_unconveyed.discard(outcome_key)
    else:
        _git_signing_unconveyed.add(outcome_key)


def _apply_git_signing(
    *,
    node_type: NodeType,
    resources: contextlib.ExitStack,
    env: "Mapping[str, str]",
    executables: "Mapping[str, Path]",
    db_path: "Path | None",
    pipeline_id: "str | None",
    run_id: "str | None",
    scratch_run_id: "str | None",
    workspace_root: Path,
    exec_cwd: Path,
    report_warning: "Callable[[str], None]",
) -> _GitSigningPolicyAdditions:
    """Apply the node's git signing conveyance to its execution inputs (REQ-SECURITY-011).

    The one place a :class:`~.git_signing.GitSigningConveyance` becomes policy
    inputs, for both the ``script`` and ``agent`` call sites. The scratch
    directory is registered on ``resources``, so the caller releases it with
    the node's other resources. A granted conveyance that delivered nothing is
    reported through ``report_warning`` and remembered so
    :func:`granted_capability_summary` does not list the capability.
    """
    signing = _git_signing_conveyance(
        db_path=db_path,
        pipeline_id=pipeline_id,
        run_id=run_id,
        workspace_root=workspace_root,
        exec_cwd=exec_cwd,
        scratch_dir=_open_git_signing_scratch(resources, scratch_run_id),
    )
    if signing.warning:
        report_warning(signing.warning)
    _record_git_signing_outcome(pipeline_id, node_type, signing)
    return _GitSigningPolicyAdditions(
        env=signing.merged_env(env),
        executables={**executables, **signing.executables},
        writable_paths=signing.writable_paths,
        socket_binds=dict(signing.socket_binds),
        file_binds=dict(signing.identity_file_binds),
    )


_GIT_BROKER_SCRATCH_PREFIX = "gp-"
_EXERCISE_BROKER_SCRATCH_PREFIX = "ex-"


def _apply_git_origin_access(
    *,
    node: PipelineNode,
    conveyed: ConveyedCapabilities,
    resources: contextlib.ExitStack,
    env: "Mapping[str, str]",
    executables: "Mapping[str, Path]",
    db_path: "Path | None",
    run_id: "str | None",
    scratch_run_id: str,
    exec_cwd: Path,
) -> GitOriginAccessAdditions:
    """Apply the run's workspace origin access to one script node (REQ-SECURITY-012).

    Raises:
        NodeExecutionError: The origin access cannot be assembled, raised before the node starts.
    """
    try:
        return apply_git_origin_access(
            node_id=node.id,
            node_capabilities=node.capabilities,
            conveyed=conveyed,
            resources=resources,
            env=env,
            executables=executables,
            db_path=db_path,
            run_id=run_id,
            open_scratch_dir=lambda: _node_tmp_dir(
                scratch_run_id, f"{_GIT_BROKER_SCRATCH_PREFIX}{uuid.uuid4().hex[:8]}"
            ),
            exec_cwd=exec_cwd,
        )
    except OriginAccessError as error:
        raise NodeExecutionError(str(error)) from error


def _exercise_run_environment(
    db_path: "Path | None", pipeline_id: "str | None", run_id: "str | None", workspace_root: Path
) -> dict[str, str]:
    """The environment of an exercise run the engine starts for a confined step.

    The exercised pipeline may use the host's Claude login exactly when an AI step of this run
    could: an exercise has a state database of its own, which holds none of the operator's grants.
    """
    environment = {
        name: value
        for name, value in os.environ.items()
        if name not in (SANDBOX_OAUTH_SESSION_ENV_VAR, SOCKET_ENV_VAR)
    }
    settings = load_sandbox_settings(workspace_root)
    has_login = settings.grant_oauth_session and _pack_may_use_claude_login(
        db_path,
        pipeline_id,
        run_id=run_id,
        workspace_root=workspace_root,
    )
    environment[SANDBOX_OAUTH_SESSION_ENV_VAR] = (
        SANDBOX_OAUTH_SESSION_GRANTED if has_login else SANDBOX_OAUTH_SESSION_DENIED
    )
    return environment


def _is_platform_file(path: "Path | None") -> bool:
    """Whether *path* is a file of a pack the running platform ships, links followed."""
    source = platform_pack_source()
    return (
        path is not None and source is not None and path.resolve().is_relative_to(source.resolve())
    )


def _apply_exercise_broker(
    access: GitOriginAccessAdditions,
    *,
    node: PipelineNode,
    script_path: "Path | None",
    resources: contextlib.ExitStack,
    environment: "Mapping[str, str]",
    scratch_run_id: str,
    workspace_root: Path,
) -> GitOriginAccessAdditions:
    """Let one confined script step ask the engine for exercise runs (``capabilities.run_exercises``).

    Raises:
        NodeExecutionError: The step's script is not one Artalized ships, or the broker cannot start.
    """
    if not _is_platform_file(script_path):
        raise NodeExecutionError(
            f"Script node '{node.id}': capabilities.run_exercises is only for the packs that "
            "Artalized includes"
        )
    scratch_dir = resources.enter_context(
        _node_tmp_dir(scratch_run_id, f"{_EXERCISE_BROKER_SCRATCH_PREFIX}{uuid.uuid4().hex[:8]}")
    )
    root = config_root(workspace_root)
    broker = ExerciseBroker(
        workspace=workspace_root,
        scratch_dir=scratch_dir,
        config_root_path=root if is_external(workspace_root, root) else None,
        environment=environment,
    )
    try:
        resources.enter_context(broker)
    except (BrokerSetupError, OSError) as error:
        raise NodeExecutionError(f"Script node '{node.id}': {error}") from error
    return dataclasses.replace(
        access,
        env={**access.env, SOCKET_ENV_VAR: str(broker.socket_path)},
        socket_binds={**access.socket_binds, broker.socket_path: broker.socket_path},
    )


_GIT_SIGNING_NODE_TYPES = frozenset({NodeType.SCRIPT, NodeType.AGENT})


def _git_signing_conveyed(
    node_type: NodeType,
    db_path: "Path | None",
    pipeline_id: str,
    run_id: "str | None",
    workspace_root: Path,
) -> bool:
    """Return whether ``git_signing`` is both granted to and conveyed for this node type.

    The single node-type policy for the capability: only ``script`` and
    ``agent`` executions can receive it, and only when the pack holds the grant
    and the latest conveyance did not fall back to a warning that delivered
    nothing (:func:`_apply_git_signing`).
    """
    return (
        node_type in _GIT_SIGNING_NODE_TYPES
        and (pipeline_id, node_type) not in _git_signing_unconveyed
        and _pack_capability_granted(
            db_path,
            pipeline_id,
            GIT_SIGNING_CAPABILITY,
            run_id=run_id,
            workspace_root=workspace_root,
        )
    )


def _script_capability_summary(
    node_type: NodeType,
    db_path: "Path | None",
    pipeline_id: str,
    run_id: "str | None",
    workspace_root: Path,
) -> tuple[str, ...]:
    """Return the capabilities of a node type outside the AI-tool call sites.

    Only a ``script`` node can hold one -- ``git_signing`` -- and only through
    its pack's grant; every other node type keeps the deny-by-default posture.
    """
    if _git_signing_conveyed(node_type, db_path, pipeline_id, run_id, workspace_root):
        return (GIT_SIGNING_CAPABILITY,)
    return ()


def _origin_access_summary(
    node_type: NodeType, node_capabilities: "NodeCapabilities | None"
) -> tuple[str, ...]:
    """Name the origin access a ``script`` node's declaration conveys (REQ-SECURITY-012)."""
    if node_type is not NodeType.SCRIPT:
        return ()
    conveyed = convey(node_capabilities, load_capability_policy())
    names = []
    if conveyed.publish_branch is not None:
        names.append("publish_branch")
    if conveyed.reads_origin:
        names.append("fetch_origin")
    if conveyed.run_exercises:
        names.append("run_exercises")
    return tuple(names)


def granted_capability_summary(
    node_type: NodeType,
    workspace_root: Path,
    db_path: "Path | None",
    pipeline_id: str,
    run_id: "str | None" = None,
    node_capabilities: "NodeCapabilities | None" = None,
    repository_access: "RepositoryAccess | None" = None,
    conveyed_credentials: Sequence[str] = (),
) -> tuple[str, ...]:
    """Return the names of capabilities granted to a node type's execution.

    REQ-PIPELINE-072 AC-002: a declarative, deterministic summary of the real
    grant decisions this module makes -- not a reconstruction of the exact
    :class:`~.sandbox.SandboxPolicy` object built at execution time (that is
    assembled per-call-site from execution-specific paths, e.g. channel
    files, that this module never re-derives generically outside its own
    execution call sites).

    - ``"network"``: granted to ``agent`` and ``agent_router`` node executions --
      the only ``network=True`` call sites in this module are
      :func:`execute_agent_node` and :func:`execute_agent_router_node`, which both
      build their policy through :func:`_agent_extension_policy`
      because each invokes the same AI tool CLI an agent node does and so
      crosses the same boundary. Every other node type keeps the sandbox's
      deny-by-default network posture (``network=False``).
    - ``"oauth_session"``: granted to the same two node types when both
      gates :func:`_oauth_session_credential_grant` itself enforces pass --
      the engine-wide :attr:`SandboxSettings.grant_oauth_session` off
      switch (on by default), and the pack's own ``oauth_session`` sandbox capability grant
      (:func:`_pack_capability_granted`).
    - ``"git_signing"``: granted to ``script`` and ``agent`` node executions
      whose pack holds the ``git_signing`` sandbox capability
      (:func:`_git_signing_conveyance`, REQ-SECURITY-011). ``agent_router``
      executions never receive it.
    - ``"credential:<NAME>"``: each of ``conveyed_credentials``, the names an
      ``agent`` execution actually received
      (:func:`take_conveyed_credentials`). They are passed in, not derived
      again, because a login resolved on the host may answer differently now.

    Used only to compose the failed-node diagnostic payload's capability
    boundary (see ``failure_diagnostic.py``) -- never to grant anything
    itself.
    """
    if node_type not in (NodeType.AGENT, NodeType.AGENT_ROUTER):
        return (
            _script_capability_summary(node_type, db_path, pipeline_id, run_id, workspace_root)
            + _origin_access_summary(node_type, node_capabilities)
            + _repository_summary(repository_access)
        )
    capabilities = ["network"]
    if load_sandbox_settings(workspace_root).grant_oauth_session and _pack_may_use_claude_login(
        db_path,
        pipeline_id,
        run_id=run_id,
        workspace_root=workspace_root,
    ):
        capabilities.append("oauth_session")
    if _git_signing_conveyed(node_type, db_path, pipeline_id, run_id, workspace_root):
        capabilities.append(GIT_SIGNING_CAPABILITY)
    if node_type is NodeType.AGENT:
        capabilities.extend(f"credential:{name}" for name in conveyed_credentials)
        capabilities.extend(_repository_summary(repository_access))
    return tuple(capabilities)


def _repository_summary(repository_access: "RepositoryAccess | None") -> tuple[str, ...]:
    """Name the declared repositories a node's grant conveys, for failure diagnostics (REQ-PIPELINE-153)."""
    if repository_access is None:
        return ()
    return tuple(f"repositories:{grant.name}" for grant in repository_access.granted)


# The exit code of a shell, and of env, for a command it did not find.
_COMMAND_NOT_FOUND_EXIT_CODE = 127


class ScriptNodeExitError(NodeExecutionError):
    """Raised when a script node's process exits non-zero with no routed outcome.

    ``returncode`` is the process exit code, carried as data so the Agent Watchdog hands it to
    a repair pipeline without anyone parsing the message (REQ-PIPELINE-133).
    """

    def __init__(self, message: str, returncode: int) -> None:
        super().__init__(message)
        self.returncode = returncode


class AssistantLoginMissingError(NodeExecutionError):
    """Raised before any spawn when the assistant has no way to authenticate.

    The message begins with
    :data:`failure_diagnostic.ASSISTANT_LOGIN_MISSING_MARKER`, which is how
    :func:`failure_diagnostic.compose_failure_diagnostic` -- it only sees the
    failure text -- classifies the failure as ``assistant_login_missing`` and so
    skips Agent Watchdog recovery.
    """


@contextlib.contextmanager
def _sandbox_limits_as_node_failure(node_id: str) -> Iterator[None]:
    """Surface a resource-limit termination as a node failure naming the limit.

    The engine persists ``str(exc)`` of a :class:`NodeExecutionError` as the
    node run's failure reason, so translating here is what puts the exceeded
    limit in front of the operator instead of an opaque engine-level crash.
    """
    try:
        yield
    except SandboxLimitExceeded as exc:
        raise NodeExecutionError(f"Node '{node_id}' {exc.ending}: {exc}") from exc


@contextlib.contextmanager
def _usage_recorded_when_the_call_is_ended(
    db_path: "Path | None",
    run_id: "str | None",
    node_id: "str | None",
    node_run_id: "str | None",
    *,
    invocation_kind: str = "agent_node",
) -> Iterator[None]:
    """Record a zero-usage partial row for an agent call the engine ends (REQ-BUG-034).

    For the invocation paths that hold no turn ledger -- the scripted mock agent and the
    blocking agent_router calls -- the usage reported before the end is
    unknown to the engine, so the row records zero with the cause of the end: the
    sandbox limit that ended the call, or, when the engine worker is signalled while the
    call runs, the cause :func:`ended_agent_calls.engine_signal_cause` names. The limit error continues
    unchanged.
    """
    recorded = False

    def record_ended_call(cause: str) -> None:
        nonlocal recorded
        if recorded:
            return
        recorded = True
        _record_node_run_usage(
            db_path,
            run_id,
            node_id,
            node_run_id,
            None,
            invocation_kind=invocation_kind,
            outcome_status="error",
            partial_cause=cause,
        )

    live_call_token = register_live_agent_call(record_ended_call)
    try:
        yield
    except SandboxLimitExceeded as exc:
        record_ended_call(exc.limit)
        raise
    finally:
        forget_live_agent_call(live_call_token)


def _check_extension_failure_cause(
    node_id: str, returncode: int, output: str, stderr: str | None = None
) -> None:
    """Raise a node failure naming why a non-zero exit was not the code's own.

    Two causes are diagnosed before an exit is reported as an ordinary
    extension failure, because both would otherwise read to the operator as a
    broken script or agent:

    A sandbox that never started. ``bwrap`` reports its own setup failure as
    exit 1 with a ``bwrap:`` diagnostic, which is exactly what a program that
    ran and failed looks like. It is checked first: nothing the extension did
    can be inferred from a process that never executed.

    A configured resource limit. A CPU breach is deterministic -- the kernel
    delivers ``SIGXCPU``. An end for memory that a control group recorded never
    gets here: it raises ``SandboxLimitExceeded``. Where the address-space
    cap is in force instead, the program itself reports the denied allocation,
    so the verdict is drawn from the captured output and only ever considered
    for a run that already failed.

    Args:
        node_id: Node whose failure reason is being composed.
        returncode: The exit code observed.
        output: Captured output consulted for memory-exhaustion markers.
        stderr: The execution's stderr when the caller has it separately.
            Defaults to ``output``, which also carries stderr at every call
            site that cannot separate the two.
    """
    _raise_if_sandbox_setup_failed(node_id, returncode, stderr if stderr is not None else output)
    limit = classify_limit_failure(returncode)
    if limit is None and returncode != 0 and shows_address_space_breach(returncode, output):
        limit = "memory"
    if limit is None:
        return
    raise NodeExecutionError(f"Node '{node_id}' was terminated for exceeding its {limit} limit")


def _sandbox_enforced(workspace_root: Path) -> bool:
    """Return whether extension code must be confined before it runs.

    Read per spawn rather than cached so an operator's setting is honoured
    without restarting the engine, and so tests can exercise both modes.
    """
    return load_sandbox_settings(workspace_root).enforced


def _raise_if_sandbox_setup_failed(node_id: str, returncode: int, stderr: str) -> None:
    """Raise a sandbox-setup failure rather than let it read as an extension bug.

    ``bwrap`` reports its own inability to build the namespace as exit 1 with a
    ``bwrap:`` diagnostic on stderr, which is indistinguishable from an
    extension exiting 1 unless the two are told apart here. Naming it keeps a
    host configuration problem from being reported to the operator as a broken
    script or agent.
    """
    diagnostic = describe_setup_failure(returncode, stderr)
    if diagnostic is None:
        return
    raise NodeExecutionError(
        f"Node '{node_id}' could not be started: the extension sandbox failed "
        f"to initialise ({diagnostic}). This is a host configuration problem, "
        f"not a failure of the node's own code."
    )


# Node-run statuses that suspend the wall-clock ceiling: the subprocess is
# frozen on something the engine does not own the clock for, so elapsed time
# in either state must not count against the node's running-time budget.
# ``hitl_needed`` is the engine-mediated human-wait state; ``paused``
# (REQ-PIPELINE-073 arch-001) is a debug-mode SIGSTOP suspension driven
# entirely by the server (see ``NodeRunStatus.PAUSED``'s docstring in
# identity.py) -- an operator inspecting or patching a paused node is not
# bounded by how quickly they act, exactly like a human answering a dialog
# prompt is not. Without this, a pause held longer than the node's configured
# wall-clock budget would be silently SIGKILLed out from under the debug
# session by this same guard.
_WALL_CLOCK_EXEMPT_NODE_RUN_STATUSES = frozenset(
    {
        NodeRunStatus.HITL_NEEDED.value,
        NodeRunStatus.PAUSED.value,
    }
)


def _node_run_awaiting_human(db_path: Path, node_run_id: str) -> bool | None:
    """Return whether the node run is currently exempt from the wall clock.

    True for a node parked on a human response (``hitl_needed``) or suspended
    for external debug inspection (``paused``, REQ-PIPELINE-073 arch-001) --
    both are engine-external waits the elapsed-time ceiling must not charge
    against the node's running-time budget.

    Returns ``None`` when the status cannot be read, which the caller treats as
    "unchanged" -- a transient database error must never be read as "the wait
    ended" and re-arm a deadline against a wait still in progress.
    """
    try:
        conn = sqlite3.connect(str(db_path))
    except sqlite3.Error:
        return None
    try:
        row = conn.execute("SELECT status FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    if row is None:
        return None
    return row[0] in _WALL_CLOCK_EXEMPT_NODE_RUN_STATUSES


async def _credit_human_wait_time(budget: WallClockBudget, db_path: Path, node_run_id: str) -> None:
    """Keep ``budget`` paused for as long as the node run is wall-clock-exempt.

    Every engine-mediated human pause transitions the node run to
    ``hitl_needed`` -- the interactive script dialog does it directly
    (:func:`_handle_dialog_pause`) and the ``human_input`` MCP tool does it
    server-side for an agent -- so that one status covers every extension
    path without an executor having to understand the dialog protocol. A
    debug-mode pause (``debug.pause_node``, REQ-PIPELINE-073) transitions the
    same column to ``paused`` entirely server-side, with no engine
    cooperation; this watcher observes that status change the same way.
    """
    while True:
        await asyncio.sleep(_HITL_STATUS_POLL_INTERVAL)
        waiting = _node_run_awaiting_human(db_path, node_run_id)
        if waiting is None:
            continue
        if waiting and not budget.paused:
            budget.begin_pause()
        elif not waiting and budget.paused:
            budget.end_pause()


def _human_wait_probe(db_path: "Path | None", node_run_id: "str | None") -> "HumanWaitProbe | None":
    """Return the synchronous counterpart of :func:`_credit_human_wait_time`.

    The non-streaming executors block in :func:`run_extension` rather than
    awaiting a drain, so they cannot run the watcher task. They hand the
    ceiling this probe instead, which reads the same ``hitl_needed`` /
    ``paused`` statuses, so both paths exclude wall-clock-exempt time from
    the same signal.

    Returns ``None`` when the run is not addressable in the state DB, which
    leaves the plain elapsed-time deadline in place.
    """
    if db_path is None or node_run_id is None:
        return None
    return lambda: _node_run_awaiting_human(db_path, node_run_id)


async def _guard_wall_clock_excluding_human_waits(
    drain: "Awaitable[None]",
    proc: "asyncio.subprocess.Process",
    limits: SandboxLimits,
    *,
    db_path: "Path | None",
    node_run_id: "str | None",
    budget: "WallClockBudget | None" = None,
) -> None:
    """Bound an execution's running time while its human waits run free.

    Without a configured limit nothing bounds the running time. A configured
    wall-clock ceiling exists to stop a runaway extension, not to put a
    deadline on a person. Without the watcher below, an agent parked on a
    ``human_input`` call is killed once the ceiling elapses even though it is
    consuming nothing.

    Args:
        budget: An existing budget to share, e.g. the interactive-script
            dialog budget that ``_handle_dialog_pause`` already pauses and
            resumes. Pauses nest (``WallClockBudget`` tracks a depth counter),
            so this watcher's debug-pause credits and the dialog monitor's
            HITL credits coexist on the same budget without double-crediting.
            Defaults to a fresh budget when the caller has none to share.
    """
    effective_budget = budget if budget is not None else WallClockBudget(limits.wall_clock_seconds)
    watcher: "asyncio.Task[None] | None" = None
    has_limit = effective_budget.limit_seconds is not None
    if has_limit and db_path is not None and node_run_id is not None:
        watcher = asyncio.create_task(
            _credit_human_wait_time(effective_budget, db_path, node_run_id)
        )
    try:
        await guard_wall_clock(drain, proc, limits, budget=effective_budget)
    finally:
        if watcher is not None:
            watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watcher


def prepare_owner_link_reach(
    policy: SandboxPolicy,
    owner_links: "tuple[OwnerLink, ...]",
    workspace_root: Path,
    exec_cwd: Path,
) -> None:
    """Make the owner links of a step resolve where it runs, just before it runs (REQ-PIPELINE-154).

    A worktree run gets the links without the owner relinking, and a step with no sandbox to bind
    them gets each home-relative path mirrored under its own ``HOME``. The policy itself is
    built without writing anything.
    """
    link_owner_links_into_worktree(owner_links, workspace_root, exec_cwd)
    if load_sandbox_settings(workspace_root).mode == "disabled":
        mirror_owner_links_into_home(owner_links, Path.home().resolve(), policy.home_dir)


def _extension_policy(
    *,
    workspace_root: Path,
    exec_cwd: Path,
    run_id: str,
    home_dir: Path | None = None,
    injected_env: "dict[str, str] | None" = None,
    writable_paths: "tuple[Path, ...]" = (),
    readable_paths: "tuple[Path, ...]" = (),
    executables: "dict[str, Path] | None" = None,
    socket_binds: "dict[Path, Path] | None" = None,
    file_binds: "dict[Path, Path] | None" = None,
    network: bool = False,
    wall_clock_seconds: float | None = None,
    repository_grants: "tuple[RepositoryGrant, ...]" = (),
    owner_links: "tuple[OwnerLink, ...]" = (),
    report_warning: "Callable[[str], None]" = warn_on_stderr,
) -> SandboxPolicy:
    """Build the confinement policy for one extension execution.

    The baseline is the workspace and nothing else. ``exec_cwd`` is added as a
    writable endpoint because a terminal-triggered run legitimately acts on a
    worktree distinct from the definition root, and both are part of the single
    workspace the execution is scoped to.

    Every other argument is an explicit grant. Callers that pass none get the
    deny-by-default posture: no network, no host environment, no filesystem
    reach beyond the workspace. The one grant no caller passes is the tool folders the
    owner approved for the workspace, which every enforced step of it receives.
    ``report_warning`` is told about each approval that is left out.

    ``HOME`` is never the workspace. It resolves, in order, to the ``home_dir``
    override (only the Claude backend passes one), then to ``<config_root>/home/``
    for a project whose config root lives outside its repository (tool caches
    persist between runs without being written into the repository), then to
    the run-scoped ``/tmp/artalized/<run_id>/home/`` (:func:`_run_home_dir`).
    """
    settings = load_sandbox_settings(workspace_root)
    resolved_home = home_dir or _external_home_dir(workspace_root) or _run_home_dir(run_id)
    # REQ-PIPELINE-154: an owner link's target and repository are writable, at the same
    # relative place under the step home when they sit under the owner's real home. Building
    # the policy writes nothing: :func:`prepare_owner_link_reach` does that before the step runs.
    writable_binds = {
        **repository_binds(repository_grants),
        **owner_link_binds(owner_links, Path.home().resolve(), resolved_home),
    }
    # An unconfined step reads the owner's global git config itself.
    identity = owner_git_identity(exec_cwd) if settings.enforced else {}
    if identity:
        identity_config = write_identity_config(_run_git_identity_dir(run_id), identity)
        readable_paths = (*readable_paths, identity_config)
        injected_env = {GIT_CONFIG_SYSTEM_VAR: str(identity_config), **(injected_env or {})}
    policy = SandboxPolicy.for_execution(
        workspace_root,
        exec_cwd,
        writable_paths=(exec_cwd, *writable_paths),
        readable_paths=readable_paths,
        executables=executables,
        socket_binds=socket_binds,
        file_binds=file_binds,
        writable_binds=writable_binds or None,
        home_dir=resolved_home,
        network=network,
        env=injected_env or {},
        limits=(
            settings.limits
            if wall_clock_seconds is None
            else replace(settings.limits, wall_clock_seconds=wall_clock_seconds)
        ),
    )
    # An unconfined step already reaches every folder, so approvals mean nothing to it.
    return with_approved_tool_folders(policy, report_warning) if settings.enforced else policy


def _step_warning_reporter(
    registry: StreamRegistry | None,
    run_id: "str | None",
    node_run_id: "str | None",
    db_path: "Path | None",
) -> "Callable[[str], None]":
    """Return a function that says a warning on stderr and on the node's own stderr stream.

    The server does not show the engine's stderr, while the node's stream is kept with
    the run and sent to its clients.
    """

    def report(warning: str) -> None:
        warn_on_stderr(warning)
        if run_id and node_run_id:
            chunk_sink = (
                _ChunkSink(IdentityStore(db_path), run_id, node_run_id) if db_path else None
            )
            _emit_and_persist(
                warning + "\n", registry, chunk_sink, run_id, node_run_id, stream="stderr"
            )

    return report


def _external_home_dir(workspace_root: Path) -> Path | None:
    """Return the created ``<config_root>/home/`` for an external config root, else ``None``."""
    root = config_root(workspace_root)
    if not is_external(workspace_root, root):
        return None
    home_dir = root / "home"
    home_dir.mkdir(parents=True, exist_ok=True)
    return home_dir


def _interpreter_symlink_bridges(interpreter: Path) -> tuple[Path, ...]:
    """Return the containing directory of every symlinked hop ``interpreter``
    resolves through before reaching a real file.

    :func:`sandbox._normalize_paths` resolves every readable path fully
    before binding it, so handing it ``interpreter`` -- or its final,
    fully-resolved target -- alone silently drops the name of any
    intermediate symlinked directory the chain passes through: a
    ``uv``-managed interpreter's unversioned ``cpython-3.12-<platform>``
    alias directory is exactly such a hop, itself a symlink to the versioned
    install it stands in for. Binding each hop's own containing directory
    instead materialises that alias entry inside the sandbox, so the venv's
    ``bin/python`` symlink resolves the same way there as it does on the
    host. Each returned directory is, by construction, reached without
    crossing a symlink itself, so a later ``.resolve()`` leaves it unchanged.
    """
    bridges: list[Path] = []
    current = interpreter
    for _ in range(8):  # generous bound against a pathological symlink chain
        if not current.is_symlink():
            break
        target = current.readlink()
        if not target.is_absolute():
            target = current.parent / target
        partial = Path(target.anchor)
        for part in target.parts[1:]:
            partial = partial / part
            if partial.is_symlink():
                bridges.append(partial.parent)
                break
        current = target
    return tuple(bridges)


def _editable_install_roots(venv_prefix: Path) -> tuple[Path, ...]:
    """Return the source roots of every editable install under ``venv_prefix``.

    An editable install (``pip install -e`` / ``uv pip install -e``, as every
    first-party tool in this repository is installed in a development
    checkout) records its real source location in a one-line ``.pth`` file
    inside ``site-packages`` rather than copying the package there. The
    sandbox has to bind that location explicitly, or the tool's own first
    import fails once its interpreter is reachable.

    Raises:
        SandboxError: When a ``.pth`` file names a source root that does not
            exist, naming the missing root rather than letting the sandboxed
            launch fail later with an unattributable import error.
    """
    roots: list[Path] = []
    for site_packages in venv_prefix.glob("lib/*/site-packages"):
        for pth_file in sorted(site_packages.glob("_editable_impl_*.pth")):
            content = pth_file.read_text(encoding="utf-8").strip()
            if not content:
                continue
            root = Path(content)
            if not root.exists():
                raise SandboxError(
                    f"editable install root '{root}' referenced by "
                    f"'{pth_file}' does not exist -- the sandboxed execution "
                    f"cannot import the platform's own package"
                )
            roots.append(root)
    return tuple(roots)


def _engine_runtime_paths() -> list[Path]:
    """Return the read-only paths every AI tool launch needs from the engine itself.

    The CLI binary and the engine's own interpreter (which the auto-wired MCP
    server is spawned from) live outside the workspace, so a sandbox that saw
    only the workspace could not exec them. These are engine-selected
    executables rather than anything the pack chose, so exposing them read-only
    grants the extension no reach it can direct.

    The CLI binary itself is the backend's concern
    (``AssistantBackend.sandbox_runtime_paths``); see
    :func:`_ai_tool_runtime_paths` for the combined set.

    A development checkout needs two grants beyond the venv itself, which a
    packaged install never does. First, the venv's ``bin/python`` is commonly
    a symlink to an interpreter outside every other bound path (a
    ``uv``-managed Python store, a pyenv shim); binding only the venv itself
    leaves that symlink dangling inside the sandbox. Second, this repository's
    own packages are installed editable, so their real sources live in the
    repository tree rather than in the venv's ``site-packages`` -- see
    :func:`_editable_install_roots`. Both failures are otherwise sequential
    and equally unattributable: an exec error naming the console script
    rather than the interpreter it could not reach, then a bare
    ``ModuleNotFoundError`` once the interpreter does launch.

    Raises:
        SandboxError: When the engine's own interpreter cannot be resolved to
            an existing file, or an editable install's recorded source root
            does not exist (see :func:`_editable_install_roots`). Both name
            what is missing rather than letting the sandboxed launch fail
            with an unattributable exec error.
    """
    engine_interpreter = Path(sys.executable)
    resolved_interpreter = engine_interpreter.resolve()
    if not resolved_interpreter.exists():
        raise SandboxError(
            f"the engine's own interpreter '{engine_interpreter}' does not "
            f"resolve to an existing file (resolved to "
            f"'{resolved_interpreter}') -- a sandboxed execution cannot launch "
            f"without it"
        )
    engine_prefix = Path(sys.prefix)
    paths: list[Path] = [
        engine_interpreter.parent,
        engine_prefix,
        resolved_interpreter,
        resolved_interpreter.parent,
        Path(sys.base_prefix).resolve(),
    ]
    paths.extend(_interpreter_symlink_bridges(engine_interpreter))
    paths.extend(_editable_install_roots(engine_prefix))
    return paths


# The directory of the platform package the engine itself was imported from.
_PLATFORM_PACKAGE_ROOT = Path(__file__).parent


def _platform_interpreter_paths(node_id: str) -> tuple[Path, ...]:
    """Return the read-only paths an ``interpreter: platform`` script needs (REQ-PIPELINE-139).

    Raises:
        NodeExecutionError: Naming the interpreter or package root that is missing,
            before the launch would fail with an exec error naming the script.
    """
    if not _PLATFORM_PACKAGE_ROOT.is_dir():
        raise NodeExecutionError(
            f"Script node '{node_id}': the platform package root "
            f"'{_PLATFORM_PACKAGE_ROOT}' does not exist, so 'interpreter: platform' "
            f"cannot import the platform"
        )
    try:
        paths = _engine_runtime_paths()
    except SandboxError as error:
        raise NodeExecutionError(f"Script node '{node_id}': {error}") from error
    return (*paths, _PLATFORM_PACKAGE_ROOT)


def _ai_tool_runtime_paths(ai_tool: str) -> tuple[Path, ...]:
    """Return the read-only paths an AI tool CLI needs in order to launch.

    The engine's own runtime plus whatever the backend registered for
    ``ai_tool`` needs readable. Binding the CLI binary makes it *readable*,
    not *findable*: the sandbox PATH is synthesized, so invoking it by name is
    the separate grant :func:`_ai_tool_executables`.
    """
    backend = resolve_backend_for_execution(ai_tool)
    paths = [*_engine_runtime_paths(), *backend.sandbox_runtime_paths()]
    return tuple(dict.fromkeys(path for path in paths if path.exists()))


def _ai_tool_executables(ai_tool: str) -> dict[str, Path]:
    """Return the grant that makes ``ai_tool`` invocable by name in a sandbox.

    See ``AssistantBackend.sandbox_executables`` for what each backend grants.
    """
    return resolve_backend_for_execution(ai_tool).sandbox_executables()


def _agent_pack_read_root(workspace_root: Path, skill: "str | None") -> Path | None:
    """Return the one pack directory an agent node may read, or ``None``.

    An agent node's bundle (``context.md``) is the only thing the engine
    resolves for it outside the workspace, and when that bundle comes from a
    first-party or referenced pack the pack is never copied into the workspace:
    the agent reads the bundle's instructions through the engine but cannot
    open any other file the pack ships (the authoring handbook, for one).

    The answer is the node's *own* pack directory, found by the same rule a
    script node's read grant uses (:func:`pack_read_grants`): never a sibling
    pack, never the tree that holds the packs, and ``None`` when the bundle
    resolves inside the workspace -- a workspace-local node gets nothing new.
    Callers grant it read-only.

    Args:
        workspace_root: Root of the target workspace.
        skill: The node's resolved bundle reference (``node.skill``); ``None``
            for an inline-prompt node, which has no bundle and so no pack.
    """
    if not skill:
        return None
    grants = pack_read_grants(workspace_root, node_directory(workspace_root, skill))
    return grants[0] if grants else None


def _report_withheld_capabilities(
    node_id: str,
    conveyed: "ConveyedCapabilities",
    *,
    registry: StreamRegistry | None,
    run_id: "str | None",
    node_run_id: "str | None",
) -> None:
    """Say on stderr, and on the node's own stream, what a declaration did not get.

    ``ConveyedCapabilities.withheld`` exists "so the run log can say so", but
    stderr alone lands in the server's own log under headless execution and
    never reaches the operator supervising through the UI. The notice is also
    emitted on the node's stderr stream when the registry and run identifiers
    are available, so the monitor shows why a declared capability did not take
    effect. Shared by every node type that conveys a declaration (``script``
    and ``agent``).
    """
    if not conveyed.withheld:
        return
    withheld_notice = (
        f"warning: node '{node_id}' declared capabilities that were not "
        f"conveyed: {', '.join(conveyed.withheld)}"
    )
    if registry is not None and run_id and node_run_id:
        _emit_and_persist(
            withheld_notice + "\n",
            registry,
            None,
            run_id,
            node_run_id,
            stream="stderr",
        )
    print(withheld_notice, file=sys.stderr)


def _agent_extension_policy(
    *,
    workspace_root: Path,
    exec_cwd: Path,
    ai_tool: str,
    pipeline_id: str,
    injected_env: "dict[str, str] | None" = None,
    writable_paths: "tuple[Path, ...]" = (),
    readable_paths: "tuple[Path, ...]" = (),
    run_id: str,
    db_path: "Path | None" = None,
    git_signing_resources: "contextlib.ExitStack | None" = None,
    node_capabilities: "NodeCapabilities | None" = None,
    node_id: "str | None" = None,
    registry: StreamRegistry | None = None,
    node_run_id: "str | None" = None,
    repository_access: "RepositoryAccess | None" = None,
) -> SandboxPolicy:
    """Build the policy for an execution that invokes an AI tool CLI.

    An agent node needs strictly more than a script node -- egress to a model
    API, a credential, and its own runtime -- and the resolution of this
    requirement's open question was that it receives no exemption for them.
    Each is therefore an explicit grant recorded here: network egress, an
    enumerated credential injection drawn from
    :data:`_AGENT_CREDENTIAL_ENV_GRANTS`, an opt-in scoped Claude Code
    OAuth-session credential copy (:func:`_oauth_session_credential_grant`,
    REQ-SECURITY-003, narrowed per-pack by REQ-SECURITY-004), read-only access
    to the engine's chosen executables -- both readable
    (:func:`_ai_tool_runtime_paths`) and invocable by name
    (:func:`_ai_tool_executables`). The caller adds the socket of the engine's own tools
    (:func:`host_engine_tools`); the state database behind them is never granted.
    Everything outside those grants stays denied, and the execution still
    cannot see any workspace but its own.

    Before anything is spawned the backend's session check
    (:meth:`~.assistant_backends.base.AssistantBackend.ensure_session_reachable`)
    runs against the granted and conveyed credentials; an assistant with no way
    to authenticate raises :class:`AssistantLoginMissingError`.

    The network grant conveys the host's network namespace, so it reaches
    loopback-bound services too; see :func:`sandbox.build_sandbox_argv` for
    that boundary.

    Args:
        pipeline_id: The running pipeline's identifier -- every caller of this
            function already has one in scope. Passed through to the
            OAuth-session grant so it can resolve the executing pipeline's
            pack (REQ-SECURITY-004); every other grant in this function is
            pipeline-identity-agnostic.
        run_id: The executing run's identifier, forwarded to the OAuth-session
            grant so it can materialise its scoped copy under a directory
            shared by every node in this run (:func:`_oauth_session_run_dir`)
            rather than a per-node one. It also keys the run-scoped home: the
            Claude directory when the backend supplies one
            (:func:`_claude_run_home_dir`, which wins over an external config
            root's home), else the policy's own resolution
            (:func:`_extension_policy`). Every grant of this function is
            therefore always evaluated for a run id.
        git_signing_resources: The calling node's resource stack
            (REQ-SECURITY-011). Passed only by the ``agent`` call site: when
            given, the node receives the signing conveyance (or the refusal
            shim) for its pack, and its scratch directory is released when the
            caller closes the stack. ``agent_router`` callers leave it ``None`` and never
            receive either.
        node_capabilities: The calling node's own ``capabilities`` request.
            Passed only by the ``agent`` call site, whose validator admits
            ``credentials`` and nothing else. Its credentials are conveyed
            through :func:`~.node_capabilities.convey` -- the same intersection
            of request and operator policy a ``script`` node gets -- and never
            through :data:`_AGENT_CREDENTIAL_ENV_GRANTS`, so an agent node that
            declares nothing receives nothing beyond that enumerated injection.
        node_id: The calling node's id, named in the withheld-credential
            notice. Only read when ``node_capabilities`` is given.
        registry: Output registry the withheld notice is also emitted through.
        node_run_id: The calling node run's identifier, for the same emission
            and for the conveyed credential names a failure diagnostic lists.
    """
    backend = resolve_backend_for_execution(ai_tool)
    granted_env = backend.credential_env(
        run_id=run_id,
        pipeline_id=pipeline_id,
        db_path=db_path,
        workspace_root=workspace_root,
        exec_cwd=exec_cwd,
    )
    channel_paths = list(writable_paths)
    credential_paths = backend.credential_paths(granted_env)
    if credential_paths:
        # The OAuth-session directory is now run-scoped
        # (_oauth_session_run_dir), not necessarily the same directory a
        # caller's own `writable_paths`/`scratch_dir` already exposes, so
        # the sandbox needs it granted explicitly here rather than through
        # incidental overlap with a caller-supplied path.
        channel_paths.extend(credential_paths)

    conveyed = convey(
        node_capabilities,
        load_capability_policy(),
        host_credentials=_host_credential_resolvers(
            node_capabilities,
            db_path=db_path,
            pipeline_id=pipeline_id,
            run_id=run_id,
            workspace_root=workspace_root,
        ),
        workspace_root=workspace_root,
        repository_access=repository_access,
    )
    _register_conveyed_credentials(node_run_id, conveyed.credentials)
    _report_withheld_capabilities(
        node_id or "<unnamed>",
        conveyed,
        registry=registry,
        run_id=run_id,
        node_run_id=node_run_id,
    )
    backend.ensure_session_reachable(
        {**granted_env, **conveyed.credentials},
        pipeline_id=pipeline_id,
        db_path=db_path,
        run_id=run_id,
        workspace_root=workspace_root,
    )
    policy_env = {**granted_env, **conveyed.credentials, **(injected_env or {})}
    executables = dict(_ai_tool_executables(ai_tool))
    socket_binds: dict[Path, Path] = {}
    file_binds: dict[Path, Path] = {}
    if git_signing_resources is not None:
        signing = _apply_git_signing(
            node_type=NodeType.AGENT,
            resources=git_signing_resources,
            env=policy_env,
            executables=executables,
            db_path=db_path,
            pipeline_id=pipeline_id,
            run_id=run_id,
            scratch_run_id=run_id,
            workspace_root=workspace_root,
            exec_cwd=exec_cwd,
            report_warning=lambda warning: print(warning, file=sys.stderr),
        )
        policy_env = signing.env
        executables = signing.executables
        channel_paths.extend(signing.writable_paths)
        socket_binds = signing.socket_binds
        file_binds = signing.file_binds

    return _extension_policy(
        workspace_root=workspace_root,
        exec_cwd=exec_cwd,
        run_id=run_id,
        home_dir=Path(granted_env["HOME"]) if "HOME" in granted_env else None,
        injected_env=policy_env,
        writable_paths=tuple(channel_paths),
        readable_paths=_ai_tool_runtime_paths(ai_tool) + tuple(readable_paths),
        executables=executables,
        socket_binds=socket_binds or None,
        file_binds=file_binds or None,
        repository_grants=conveyed.repositories,
        owner_links=conveyed.owner_links,
        network=True,
        report_warning=_step_warning_reporter(registry, run_id, node_run_id, db_path),
    )


# The AI tool aborts an MCP call that stays silent for 30 minutes, which a
# `human_input` call does until a person answers. A per-server `timeout` raises
# both that idle window and the call's overall limit. The value stays below the
# 2**31 ms a JavaScript timer can hold (about 23 days).
HUMAN_WAIT_MCP_TIMEOUT_MS = 2_000_000_000

# The name the engine's MCP server has in a step's MCP config.
ENGINE_TOOLS_SERVER_NAME = "artalized"


def build_mcp_config(
    run_id: str,
    node_id: str,
    db_path: "Path | str | None" = None,
    *,
    interactive: bool = False,
    variable_scope: str | None = None,
    workspace_root: "Path | str | None" = None,
    extra_servers: "dict[str, dict] | None" = None,
    always_load_tools: "tuple[str, ...]" = (),
) -> dict:
    """Build the MCP server configuration dict for a single node invocation.

    The Artalized MCP server is injected for every LLM-invoking node. It runs outside the
    sandbox of the node (:func:`host_engine_tools`), and the node reaches it through a relay
    (:func:`write_mcp_config_file`). Pipeline YAML never references the MCP server — it is
    auto-wired by the engine and invisible to pipeline authors.

    REQ-PIPELINE-033 AC-001/AC-002: the spawn's *entire* node-identifying
    contract is env vars — ``ARTALIZED_RUN_ID``, ``ARTALIZED_NODE_ID``,
    ``ARTALIZED_DB_PATH``, plus ``ARTALIZED_VARIABLE_SCOPE``. No CLI argument
    identifies the node; ``node_run_id`` (needed by the pre-existing
    ``write_draft``/``human_input`` tools) is derived server-side from
    ``(run_id, node_id)`` via the ``node_runs`` table rather than passed here
    (see ``server/artalized_server/mcp.py::McpServer._resolve_node_run_id``).

    ``ARTALIZED_RUN_ID`` and ``ARTALIZED_VARIABLE_SCOPE`` are deliberately two
    distinct values (bug-006): the run id keys the ``node_runs``/``runs`` rows
    and the on-disk run directory, which exist once per real run, while the
    variable scope keys ``run_variables``, which a sub-run namespaces per
    invocation (``<run_id>/<invocation key>``). Collapsing them made every
    ``agent`` node inside a subpipeline write its outputs into a scope the
    engine did not read back.

    Args:
        run_id: The run's identifier (REQ-PIPELINE-029/008 UUIDv7).
        node_id: The node's stable storage key (AC-001a: the UUID when the
            YAML declares ``uuid:``, else the short id — callers pass
            ``models.storage_key(node)``, never the raw author id).
        db_path: State DB path so the MCP server reads/writes the same
            SQLite database as the engine. Defaults to
            ``~/.artalized/state.db`` when ``None`` (mirrors
            ``server/artalized_server/mcp.py``'s own ``DEFAULT_DB_PATH`` fallback) —
            ``ARTALIZED_DB_PATH`` must always be set (AC-001), so callers
            that never track an explicit DB path still get a working spawn.
        interactive: When ``True``, passes ``--interactive`` to the MCP
            server, which activates the built-in ``human_input`` tool for
            the agent (REQ-PIPELINE-027 AC-003) — a mode flag, not an
            identity-bearing argument.
        variable_scope: The ``run_variables`` scope key the node's
            ``write_output``/``read_input`` calls must use. Defaults to
            ``run_id``, which is correct for every top-level run; a sub-run
            passes its qualified namespace instead.
        workspace_root: The workspace whose config root the MCP server must
            resolve run and contract paths under.
        extra_servers: Resolved definitions of an isolated node's declared
            ``mcp_servers`` (REQ-PIPELINE-085), by name, written beside
            ``artalized``. ``None`` adds nothing.
        always_load_tools: The engine tools this node certainly calls
            (REQ-PIPELINE-115). When non-empty the ``artalized`` entry carries
            the CLI's ``alwaysLoad: true`` -- every tool of that server is then
            in the first turn's prompt instead of behind tool search -- and the
            names travel in ``ARTALIZED_ALWAYS_LOAD_TOOLS`` so the server marks
            every other tool it lists deferred. Empty leaves the entry exactly
            as before: all engine tools stay deferred.

    Returns:
        Dict conforming to the Claude Code MCP config schema. Pass this to
        :func:`write_mcp_config_file` to get a file path suitable for
        ``--mcp-config``.
    """
    effective_db_path = db_path if db_path is not None else _DEFAULT_DB
    mcp_args = ["--interactive"] if interactive else []
    server_env = {
        RUN_ID_ENV_VAR: run_id,
        NODE_ID_ENV_VAR: node_id,
        "ARTALIZED_DB_PATH": str(effective_db_path),
        "ARTALIZED_VARIABLE_SCOPE": (variable_scope if variable_scope is not None else run_id),
    }
    # The host-side MCP server resolves run and contract paths under the
    # workspace's config root; an external root reaches it only through this env.
    if workspace_root is not None:
        resolved_root = config_root(workspace_root)
        if resolved_root != default_config_root(workspace_root):
            server_env[CONFIG_ROOT_ENV_VAR] = str(resolved_root)
    engine_server: dict = {
        "command": _resolve_mcp_server_exe(),
        "args": mcp_args,
        "env": server_env,
    }
    if interactive:
        engine_server["timeout"] = HUMAN_WAIT_MCP_TIMEOUT_MS
    if always_load_tools:
        engine_server["alwaysLoad"] = True
        server_env[ALWAYS_LOAD_TOOLS_ENV_VAR] = ",".join(always_load_tools)
    return {
        "mcpServers": {
            **(extra_servers or {}),
            ENGINE_TOOLS_SERVER_NAME: engine_server,
        }
    }


def host_engine_tools(config: dict, workspace_root: Path) -> EngineToolsHost:
    """Return the host of the engine's MCP server that *config* describes, to enter as a context.

    Args:
        config: MCP config dict (from :func:`build_mcp_config`).
        workspace_root: The workspace the server runs in.
    """
    server = config["mcpServers"][ENGINE_TOOLS_SERVER_NAME]
    return EngineToolsHost([server["command"], *server["args"]], server["env"], workspace_root)


def write_mcp_config_file(config: dict, tmp_dir: Path, engine_tools_socket: Path) -> Path:
    """Write the MCP config a step reads to a temp JSON file and return its path.

    Named ``mcp.json`` per REQ-PIPELINE-033 AC-001's literal example path
    (``/tmp/artalized/<run_id>/<node_id>/mcp.json``).

    The step's own entry for the engine's server names a relay to *engine_tools_socket* in place
    of the server itself, which runs outside the sandbox (:class:`EngineToolsHost`). Its identity
    and the path of the database stay outside with it.

    Args:
        config: MCP config dict (from :func:`build_mcp_config`).
        tmp_dir: Directory in which to create the temp file.
        engine_tools_socket: The socket of the running :class:`EngineToolsHost`.

    Returns:
        Path to the written JSON file.
    """
    servers = config["mcpServers"]
    hosted = {
        key: value for key, value in servers[ENGINE_TOOLS_SERVER_NAME].items() if key != "env"
    }
    relay = {
        **hosted,
        "command": sys.executable,
        "args": ["-I", engine_tools_relay.__file__, str(engine_tools_socket)],
    }
    config_path = tmp_dir / "mcp.json"
    config_path.write_text(
        json.dumps({**config, "mcpServers": {**servers, ENGINE_TOOLS_SERVER_NAME: relay}})
    )
    return config_path


# Root of the per-invocation MCP working directories (REQ-PIPELINE-033 AC-001).
_NODE_TMP_ROOT = default_scratch_root()
_RUN_HOME_SUBDIR = "home"
_CLAUDE_HOME_SUBDIR = "claude-home"
_GIT_IDENTITY_SUBDIR = "git-identity"


def run_scratch_root() -> Path:
    """Return the root of the run-scoped scratch directories (`/tmp/artalized`)."""
    return _NODE_TMP_ROOT


def _claim_node_tmp_dir(run_directory: Path, node_id: str) -> Path:
    """Create and return a directory under ``run_directory`` that no other invocation holds.

    ``mkdir`` without ``exist_ok`` is the claim: of several threads or processes
    asking for the same name it succeeds for exactly one.
    """
    run_directory.mkdir(parents=True, exist_ok=True)
    claimed: Path | None = None
    attempt = 1
    while claimed is None:
        candidate = run_directory / (node_id if attempt == 1 else f"{node_id}-{attempt}")
        try:
            candidate.mkdir()
            claimed = candidate
        except FileExistsError:
            attempt += 1
    return claimed


@contextlib.contextmanager
def _node_tmp_dir(run_id: str, node_id: str):
    """Yield the per-invocation working directory for a node.

    Creates ``/tmp/artalized/<run_id>/<node_id>/`` before yielding and
    removes it in a ``finally`` block once the caller's block exits — on
    both success and failure — so it never survives past node completion
    (REQ-PIPELINE-033 AC-006). A cleanup failure (e.g. a concurrent
    deletion, a permission issue) is logged to stderr rather than raised,
    so a transient filesystem hiccup on teardown never masks the node's
    real success/failure outcome.

    The directory is claimed with an atomic ``mkdir``. Concurrent branches of a
    parallel fan-out that call the same pipeline run the same node of it under
    one run id, so they ask for the same ``<run_id>/<node_id>``: the first
    caller gets that name and the others a numbered sibling
    (``<node_id>-2``, ...), so one invocation's cleanup never removes the files
    another is still using.
    """
    prepare_scratch_root(_NODE_TMP_ROOT)
    tmp_dir = _claim_node_tmp_dir(_NODE_TMP_ROOT / run_id, node_id)
    try:
        yield tmp_dir
    finally:
        try:
            shutil.rmtree(tmp_dir)
        except OSError as exc:
            print(
                f"warning: failed to clean up MCP tmp dir {tmp_dir}: {exc}",
                file=sys.stderr,
            )


def _oauth_session_run_dir(run_id: str) -> Path:
    """Return the run-scoped directory the OAuth-session grant is materialised into.

    Bug: a ``context: shared`` node resuming a predecessor's session
    (``--resume <session_id>``) failed with "No conversation found with
    session ID" whenever the OAuth-session grant was active, because that
    grant previously pointed ``HOME``/``CLAUDE_CONFIG_DIR`` at the *node's*
    per-execution scratch directory (:func:`_node_tmp_dir`), which is
    removed the instant that one node's execution finishes. The ``claude``
    CLI's own session store lives under ``HOME``, so by the time the next
    node in the chain tried to resume, the directory holding that session
    was already gone -- a different directory entirely, not merely a stale
    one. Keying this directory by ``run_id`` alone, and leaving it in place
    for the run's whole duration (see :func:`cleanup_run_home_dirs`
    for its actual removal), gives every node in one run -- and so every
    node in one ``context: shared`` chain -- the same ``HOME``, so the CLI's
    session store persists across the resume.

    Created lazily and idempotently: every caller within the same run
    computes and ensures the identical path, so no separate "run start"
    hook is needed to set it up.
    """
    return _run_scoped_dir(run_id, _OAUTH_SESSION_SCRATCH_SUBDIR)


def _run_scoped_dir(run_id: str, subdir: str) -> Path:
    """Return ``/tmp/artalized/<run_id>/<subdir>``, created lazily and idempotently."""
    prepare_scratch_root(_NODE_TMP_ROOT)
    run_dir = _NODE_TMP_ROOT / run_id / subdir
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir


def _run_home_dir(run_id: str) -> Path:
    """Return the run-scoped ``HOME`` every non-Claude execution of a run shares.

    It lives outside every workspace, so a tool that writes under ``$HOME``
    (corepack's ``~/.cache``, a package manager's dot directory) never dirties
    the repository. It is kept apart from the Claude directories, which can hold
    a copy of the operator's credentials, so a script node never receives them.
    """
    return _run_scoped_dir(run_id, _RUN_HOME_SUBDIR)


def _claude_run_home_dir(run_id: str) -> Path:
    """Return the run-scoped Claude directory used when no OAuth session is conveyed.

    It is the ``HOME`` and ``CLAUDE_CONFIG_DIR`` of every Claude Code execution
    of the run that holds no credential copy, so a ``context: shared`` node
    finds its predecessor's session store.
    """
    return _run_scoped_dir(run_id, _CLAUDE_HOME_SUBDIR)


def _run_git_identity_dir(run_id: str) -> Path:
    """Return the run-scoped directory of the owner's git name and email, read-only to every step."""
    return _run_scoped_dir(run_id, _GIT_IDENTITY_SUBDIR)


def cleanup_run_home_dirs(run_id: str) -> None:
    """Remove every run-scoped home directory of ``run_id``.

    That is the plain run home (:func:`_run_home_dir`), the Claude home
    (:func:`_claude_run_home_dir`), the git identity (:func:`_run_git_identity_dir`) and the
    OAuth-session directory (:func:`_oauth_session_run_dir`); the run directory itself goes only when
    nothing else remains in it. Called by a run's driver once the DAG finishes,
    success or failure, and by an execution that synthesized its own run id.
    Best effort, mirroring :func:`_node_tmp_dir`: a failure is logged to stderr
    rather than raised, so a teardown hiccup never masks the run's outcome. A
    no-op when none of the directories was created.
    """
    run_root = _NODE_TMP_ROOT / run_id
    for subdir in (
        _RUN_HOME_SUBDIR,
        _CLAUDE_HOME_SUBDIR,
        _GIT_IDENTITY_SUBDIR,
        _OAUTH_SESSION_SCRATCH_SUBDIR,
    ):
        run_dir = run_root / subdir
        if not run_dir.exists():
            continue
        try:
            shutil.rmtree(run_dir)
        except OSError as exc:
            print(
                f"warning: failed to clean up run home dir {run_dir}: {exc}",
                file=sys.stderr,
            )
    with contextlib.suppress(OSError):
        run_root.rmdir()


def _is_new_session(context: ContextMode, predecessor_session_id: str | None) -> bool:
    """Return True when the CLI invocation will start a new session.

    A session is new whenever ``--resume`` is NOT added to the command: either
    the node runs in ``fresh`` mode, or it runs in ``shared`` mode but no
    predecessor session is available (e.g. first node in the pipeline).
    """
    return not (context in _SESSION_CONTINUING_MODES and predecessor_session_id)


def _load_node_bundle_context(
    workspace_root: Path,
    skill: str,
    interpolate_inputs: bool = False,
    bundle_text: str | None = None,
    *,
    interactive: bool,
) -> str | None:
    """Read ``context.md`` from the node bundle directory, if present.

    Args:
        workspace_root: Root of the target workspace.
        skill: Bare or qualified node reference (e.g. ``"git-ops:optimize"``).
        interpolate_inputs: Whether the node's inputs are interpolated into its
            prompt (``resolve_interpolated_inputs`` returned values). Selects
            the input segment's delivery variant, so an interpolating node is
            never shown a ``read_input`` call to make (REQ-EXTENSION-099).
        bundle_text: The bundle's text with its config regions and sites already
            resolved for this run (REQ-PIPELINE-143); read from the workspace
            unresolved when ``None``.
        interactive: Whether the node is ``interactive: true``, the only kind that
            has the ``human_input`` tool. Selects the output segment: the HITL
            dialogue loop for an interactive node, the non-interactive commit
            segment for any other, so a headless node is never told to hold a
            dialogue it cannot.

    The returned text is further composed with the two fixed MCP segments
    (see ``agent_mcp_segments.py``) around the bundle's own content, unless
    the bundle already carries the FIXED markers itself.

    Returns:
        File content as a string, or ``None`` when the file is absent or empty.
    """
    content = (
        bundle_text if bundle_text is not None else read_node_bundle_text(workspace_root, skill)
    )
    if content is None:
        return None
    # Compose the two fixed MCP segments around the bundle's own text. A
    # bundle that already carries the FIXED markers (a hand-written bundle, or any
    # other pack that has not migrated to segment-free bundles) is left
    # untouched -- this is the compatibility hinge, covered by
    # test_agent_mcp_segments.py.
    return compose_bundle_context(content, interpolate_inputs, interactive=interactive)


# An agent process that has written its final result message and does not exit is ended by
# the engine after this many seconds (REQ-PIPELINE-121). Operators tune it, or turn the
# watchdog off with 0, through this engine environment variable; it is deliberately not a
# per-node field, so no new node construct exists to demonstrate.
AGENT_STALL_GRACE_ENV_VAR = "ARTALIZED_AGENT_STALL_GRACE_SECONDS"
DEFAULT_AGENT_STALL_GRACE_SECONDS = 60.0


def agent_stall_grace_seconds() -> float | None:
    """Return the post-result stall grace period in seconds, or ``None`` when disabled.

    A missing or unparseable value falls back to the default; ``0`` (or a negative
    value) disables the watchdog.
    """
    raw = os.environ.get(AGENT_STALL_GRACE_ENV_VAR)
    if raw is None or not raw.strip():
        return DEFAULT_AGENT_STALL_GRACE_SECONDS
    try:
        seconds = float(raw)
    except ValueError:
        print(
            f"warning: {AGENT_STALL_GRACE_ENV_VAR}={raw!r} is not a number; "
            f"using {DEFAULT_AGENT_STALL_GRACE_SECONDS:g} seconds",
            file=sys.stderr,
        )
        return DEFAULT_AGENT_STALL_GRACE_SECONDS
    return seconds if seconds > 0 else None


def _missing_required_outputs(
    node: PipelineNode,
    workspace_root: Path,
    db_path: "Path | None",
    run_id: str,
    output_scope: str,
) -> list[str]:
    """Return the required declared outputs an agent node has not yet written.

    Reads the same ``run_variables`` rows ``write_output`` persists, so it answers
    "would the engine's output validation find every required key" without raising.
    A node delivering its outputs through its final message has nothing to write
    through the tool and reports none missing.
    """
    if node.output_delivery == OutputDelivery.FINAL_MESSAGE or db_path is None:
        return []
    if node.contract:
        schema = load_contract(workspace_root, node.contract).output
    else:
        schema = node.output_schema
    required = [key for key, declared in schema.items() if declared.required]
    if not required:
        return []
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            "SELECT key FROM run_variables WHERE run_id = ? AND scope = ?",
            (run_id, output_scope),
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    finally:
        conn.close()
    written = {row[0] for row in rows}
    return [key for key in required if key not in written]


def _certainly_needed_output_keys(node: PipelineNode, workspace_root: Path) -> "tuple[str, ...]":
    """Return the output keys an agent node's spawn certainly needs to write.

    Mirrors :func:`engine._resolve_node_output_schema`'s agent branch: a
    contract-based node's declared outputs live in the contract JSON file
    (``node.output_schema`` is empty on the node itself for that case), while
    an inline-prompt node (no ``contract:``) declares them inline via
    ``outputs:`` in the pipeline YAML, already parsed onto ``node.output_schema``
    (REQ-PIPELINE-036 AC-004). Decides whether ``write_output`` is loaded up
    front at spawn time -- a node with neither source returns ``()``, so
    ``write_output`` stays deferred (AC-003). A node declaring
    ``output_delivery: final_message`` (REQ-PIPELINE-116) never writes through
    the tool, so it also returns ``()``.
    """
    if node.output_delivery == OutputDelivery.FINAL_MESSAGE:
        return ()
    if node.contract:
        return tuple(load_contract(workspace_root, node.contract).output)
    return tuple(node.output_schema)


def _certainly_needed_engine_tools(
    node: PipelineNode,
    workspace_root: Path,
    interpolated_inputs: "dict[str, str] | None" = None,
) -> "tuple[str, ...]":
    """Return the engine MCP tools an agent node's spawn certainly calls.

    REQ-PIPELINE-115 AC-001/AC-002: ``read_input`` for declared input keys the
    prompt does not interpolate, ``write_output`` when the node declares output
    keys it writes through the tool (a REQ-PIPELINE-116 ``final_message`` node
    returns them in its final message instead, so ``write_output`` is not
    certainly needed), ``human_input`` when the node is interactive. Anything
    not returned here stays deferred behind tool search.
    """
    needed: list[str] = []
    if node.input_map and interpolated_inputs is None:
        needed.append("read_input")
    if _certainly_needed_output_keys(node, workspace_root):
        needed.append("write_output")
    if node.interactive:
        needed.append("human_input")
    return tuple(needed)


# REQ-PIPELINE-065 AC-006: conservative character budget for a node's
# interpolated input values. Sized well under the smallest context window
# across supported Claude models (200K tokens), using a conservative
# ~2-characters-per-token floor (real text is rarely denser than this) so the
# guard trips before the API would reject the request for context-window
# overflow -- never after. Leaves headroom for the rest of the prompt
# (skill/context/I-O-manifest/instructions) and the model's response.
_MAX_INTERPOLATED_PROMPT_CHARS = 400_000


class InterpolatedInputTooLargeError(Exception):
    """Raised when a node's interpolated input values would overflow the agent's
    context window (REQ-PIPELINE-065 AC-006).

    Detected eagerly -- before the agent subprocess spawns -- so an oversized
    interpolated value is a reported, detected failure rather than a silently
    truncated prompt.
    """

    def __init__(self, node_id: str, observed_chars: int) -> None:
        self.node_id = node_id
        self.observed_chars = observed_chars
        super().__init__(
            f"node '{node_id}': interpolated input values total "
            f"{observed_chars} characters, exceeding the "
            f"{_MAX_INTERPOLATED_PROMPT_CHARS}-character interpolation budget "
            f"(REQ-PIPELINE-065 AC-006) -- reduce the input size or unset "
            f"'interpolate_inputs' on this node so the value is read lazily "
            f"via read_input instead"
        )

    def envelope(self) -> dict:
        return {
            "code": "interpolated_input_too_large",
            "node_id": self.node_id,
            "observed_chars": self.observed_chars,
            "limit_chars": _MAX_INTERPOLATED_PROMPT_CHARS,
        }


def resolve_interpolated_inputs(
    node: PipelineNode, resolved_inputs: dict[str, str]
) -> dict[str, str] | None:
    """Return the resolved inputs to interpolate into ``node``'s prompt, or ``None``.

    REQ-PIPELINE-065 AC-001/AC-002: only an ``agent`` node with
    ``interpolate_inputs: true`` interpolates -- every other node (or an
    opted-out agent node) returns ``None``, leaving the ``read_input``-based
    prompt (the default mode) unchanged, so both modes coexist on the same
    pipeline with no code change between runs.

    Args:
        node: The node about to be dispatched.
        resolved_inputs: This node's ``input:`` map, already resolved against
            upstream outputs/pipeline variables (the same dict the caller
            writes to the ``run_variables`` store for ``read_input``).

    Returns:
        ``resolved_inputs`` unchanged when interpolation is opted in for this
        node, else ``None``.

    Raises:
        InterpolatedInputTooLargeError: the total encoded size of the values
            headed for interpolation would overflow the agent's context
            window (AC-006).
    """
    if node.type != NodeType.AGENT or not node.interpolates_inputs:
        return None
    total_chars = sum(len(value) for value in resolved_inputs.values())
    if total_chars > _MAX_INTERPOLATED_PROMPT_CHARS:
        raise InterpolatedInputTooLargeError(node.id, total_chars)
    return resolved_inputs


# REQ-EXTENSION-099: an empty interpolated value rendered as nothing under its
# heading reads as a missing value, and an agent then calls read_input to fetch
# it. The manifest names the empty value instead.
EMPTY_INTERPOLATED_VALUE_TEXT = (
    "_(empty: this key resolved to an empty value. It is not missing; "
    "do not call `read_input` for it.)_"
)


def _build_io_manifest(
    node: PipelineNode,
    workspace_root: Path,
    interpolated_inputs: dict[str, str] | None = None,
) -> str | None:
    """Build the static I/O manifest for an agent node's prompt (REQ-PIPELINE-064).

    Sourced from two static declarations -- the pipeline config's map-form
    ``input:`` block (``node.input_map``) and the node's output schema (the
    contract-based agent's ``contract.json``, resolved the same way
    :func:`_resolve_node_output_schema <artalized_pipeline.engine._resolve_node_output_schema>`
    does, or an inline-prompt agent's own ``node.output_schema``). With
    ``interpolated_inputs`` left at its default ``None`` the manifest carries
    no resolved values at all, so the text is byte-identical across runs of
    the same pipeline configuration (REQ-PIPELINE-064 AC-003). It is
    generated content: it augments the prompt at build time and is never
    written into the node's ``context.md``.

    Args:
        node: The agent node whose manifest is being built.
        workspace_root: Root of the target workspace (for contract resolution).
        interpolated_inputs: Resolved values for this node's input keys, from
            :func:`resolve_interpolated_inputs`, when the node opted into
            interpolation (REQ-PIPELINE-065 AC-001/AC-002); ``None`` (the
            default) keeps every input key on the ``read_input`` path
            unchanged. When provided, every key in ``node.input_map`` is
            interpolated -- opt-in is per node, not per key -- so the
            "call read_input" instruction is dropped entirely in favor of the
            resolved values embedded directly in this section.

    Returns:
        The manifest as a markdown-formatted string, or ``None`` when the
        node declares neither inputs nor outputs (nothing to list).

    Raises:
        BindingValidationError: If ``node.contract`` is set but its contract
            file cannot be loaded. This moves a failure that previously
            surfaced only after the agent subprocess exited (the same
            ``load_contract`` call already runs unconditionally in
            ``_validate_and_store_outputs`` once the node finishes) to before
            that subprocess is spawned at all -- a node with a missing
            contract file was already guaranteed to fail; it now does so
            without first paying for the invocation.
    """
    input_keys = sorted(node.input_map)
    output_schema = resolve_declared_output_schema(node, workspace_root)
    if not input_keys and not output_schema:
        return None

    source_description = (
        "the pipeline configuration and the node's contract"
        if node.contract
        else "the pipeline configuration"
    )
    sections = [
        "## I/O Manifest",
        "",
        (
            f"Declared input and output keys for this node, generated from {source_description}. "
            "Key names and types only -- no resolved values."
            if interpolated_inputs is None
            else (
                f"Declared input and output keys for this node, generated from "
                f"{source_description}."
            )
        ),
    ]
    if input_keys and interpolated_inputs is not None:
        # REQ-PIPELINE-065 AC-001: interpolation is per node, so every
        # declared input key is embedded here instead of instructing
        # read_input -- the agent performs no read_input call for any of
        # these keys. A dedicated subsection per key (rather than an inline
        # `- key: value` line) keeps a multi-line resolved value intact.
        sections += [
            "",
            "### Inputs (interpolated)",
            "",
            (
                "Resolved values for the keys below are already provided -- do not call "
                "`read_input` for these keys:"
            ),
        ]
        sections += interpolated_input_blocks(
            input_keys,
            interpolated_inputs,
            heading="####",
            empty_text=EMPTY_INTERPOLATED_VALUE_TEXT,
            conditions=node.input_conditions,
        )
    elif input_keys:
        sections += [
            "",
            "### Inputs",
            "",
            "Call `read_input` once for each key below:",
            "",
        ]
        sections += [
            f"- `{key}`"
            + (
                f" {held_condition_note(node.input_conditions[key])}"
                if key in node.input_conditions
                else ""
            )
            for key in input_keys
        ]
    if output_schema and node.output_delivery == OutputDelivery.FINAL_MESSAGE:
        # REQ-PIPELINE-116 AC-002: no write_output directive -- the node ends
        # its final message with the structured block instead.
        sections += [
            "",
            "### Outputs",
            "",
            (
                "Do not call `write_output`. End your final message with exactly one "
                "fenced ```json block holding a JSON object that maps each key below "
                "to its value; an optional key may be omitted. Put nothing after the "
                "block:"
            ),
            "",
        ]
        sections += output_key_lines(output_schema)
    elif output_schema:
        if len(output_schema) > 1:
            outputs_directive = (
                "Write every key below in ONE `write_output` call by passing an "
                "`outputs` object map (`{key: value, ...}`) instead of `name`/`value`; "
                "an optional key may be omitted:"
            )
        else:
            outputs_directive = (
                "Call `write_output` for each required key below; an optional key may be omitted:"
            )
        sections += ["", "### Outputs", "", outputs_directive, ""]
        sections += output_key_lines(output_schema)
    return "\n".join(sections)


def _build_llm_command(ai_tool: str, *args, **kwargs) -> list[str]:
    """Build the agent CLI argv through the backend registered for ``ai_tool``."""
    return resolve_backend_for_execution(ai_tool).build_agent_command(*args, **kwargs)


# Invocation kinds that re-run a node run whose first attempt already recorded its route.
_REATTEMPT_INVOCATION_KINDS = frozenset({"output_schema_retry", "watchdog_recovery"})


def _route_node(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    *,
    run_id: str | None,
    node_run_id: str | None,
    db_path: "Path | None",
    registry: "StreamRegistry | None",
    route: SingleShotRoute | None = None,
    invocation_kind: str | None = None,
) -> AssistantBackend:
    """Return the backend for ``node``, recording its serving path and announcing a fallback.

    The one dispatch step shared by the agent and agent_router paths. ``route`` is the one
    the engine already resolved for this node run and passes to every attempt of it.
    Resolving here when it is absent is the default for a direct caller that has no
    engine (a unit test, the replay executor), which makes exactly one call and so
    one decision. The serving path is recorded and a fallback announced on the first
    attempt only: an output-schema retry or a watchdog recovery re-invokes the same
    node run and must not repeat the notice.
    """
    resolved = route if route is not None else resolve_single_shot_route(node, pipeline_config)
    if invocation_kind not in _REATTEMPT_INVOCATION_KINDS:
        _record_single_shot_route(node, resolved, run_id, node_run_id, db_path, registry)
    return resolved.backend


def _record_single_shot_route(
    node: PipelineNode,
    route: SingleShotRoute,
    run_id: str | None,
    node_run_id: str | None,
    db_path: "Path | None",
    registry: "StreamRegistry | None",
) -> None:
    """Record a single-shot node run's serving path and announce a fallback on its stderr.

    A ``messages_batch`` route is recorded and never announced: a batch node has no
    fallback to the subscription.

    The routing module only decides the route; persisting it and composing the notice
    belong with the runner's other node-run output. The notice never names a
    credential value.
    """
    if route.served_by is None or db_path is None or node_run_id is None or run_id is None:
        return
    identity_store = IdentityStore(db_path)
    identity_store.record_node_run_served_by(node_run_id, route.served_by)
    if route.served_by != SERVED_BY_CLAUDE_CODE_FALLBACK:
        return
    if route.backend.capabilities.single_shot_reroute:
        notice = (
            f"node '{node.id}' is single-shot but no Messages API credential is configured "
            f"(set ARTALIZED_MESSAGES_API_KEY on the server); running it in a Claude Code "
            f"session on the subscription instead.\n"
        )
    else:
        notice = (
            f"node '{node.id}' is single-shot but backend '{route.backend.name}' cannot use "
            f"the Messages API; running it in a session on that backend instead.\n"
        )
    _emit_and_persist(
        notice,
        registry,
        _ChunkSink(identity_store, run_id, node_run_id),
        run_id,
        node_run_id,
        "stderr",
    )


def _evaluate_jsonpath(expression: str, document: object) -> object:
    """Evaluate a simple dot-notation JSONPath expression against a JSON document.

    Supports ``$.field`` and nested ``$.field1.field2`` paths.  Returns the
    resolved value, or ``None`` when the path does not resolve.  Only dict
    traversal is supported; list indexing (``[0]``) is not.

    Args:
        expression: JSONPath expression starting with ``$``.
        document: Parsed JSON document (any JSON-compatible Python object).

    Returns:
        Resolved value, or ``None`` when the path does not exist.

    Raises:
        NodeExecutionError: If the expression does not start with ``$``.
    """
    if not expression.startswith("$"):
        raise NodeExecutionError(f"JSONPath expression must start with '$'; got {expression!r}")
    path = expression[1:].lstrip(".")
    current: object = document
    if not path:
        return current
    for part in path.split("."):
        part = part.strip()
        if not part:
            continue
        if not isinstance(current, dict):
            return None
        if part not in current:
            return None
        current = current[part]
    return current


def _resolve_script_output_channel(
    outputs_config: ScriptOutputsConfig,
    node_id: str,
    returncode: int,
    stdout: str,
    output_file_path: Path | None = None,
) -> str:
    """Determine the output channel name after a script terminates.

    Evaluates the configured routing mode against the script's exit signal and
    returns the matching output name from the config map.  Falls back to the
    ``default`` output when no entry matches.  Raises ``NodeExecutionError``
    when no match and no default is configured.

    Args:
        outputs_config: Parsed outputs routing configuration.
        node_id: Node identifier for error messages.
        returncode: Script exit code.
        stdout: Full stdout text from the script.
        output_file_path: Path to the ARTALIZED_OUTPUT_FILE temp file; only
            used (and required) for ``mode: output_file``.

    Returns:
        The matched output name (channel key for downstream routing).

    Raises:
        NodeExecutionError: If no output matches and no default is configured,
            or if ``output_file`` mode encounters a file/JSON/path error.
    """
    if outputs_config.mode == "return_code":
        signal = _match_return_code(outputs_config, returncode, node_id)
    elif outputs_config.mode == "stdout":
        signal = _match_stdout(outputs_config, stdout, node_id)
    else:
        signal = _match_output_file(outputs_config, node_id, output_file_path)

    return signal


def _match_return_code(cfg: ScriptOutputsConfig, returncode: int, node_id: str) -> str:
    """Resolve a return-code mode output channel (AC-002, AC-005).

    Matching priority:
    1. Explicit integer key that equals the exit code (highest priority).
    2. Reserved word ``success`` when exit code is 0.
    3. Reserved word ``failure`` when exit code is non-zero and no explicit
       integer key matched.
    """
    # Pass 1: explicit integer literal keys (highest priority).
    for key, output_name in cfg.map.items():
        if isinstance(key, str) and key not in ("success", "failure"):
            try:
                if int(key) == returncode:
                    return output_name
            except (ValueError, TypeError):
                pass

    # Pass 2: reserved words.
    if returncode == 0 and "success" in cfg.map:
        return cfg.map["success"]
    if returncode != 0 and "failure" in cfg.map:
        return cfg.map["failure"]

    if cfg.default is not None:
        return cfg.default
    raise NodeExecutionError(
        f"Script node '{node_id}' (mode: return_code): exit code {returncode} "
        f"did not match any map entry {list(cfg.map.keys())} and no default is configured"
    )


def _last_nonempty_stdout_line(stdout: str) -> str:
    """Return the last non-empty, whitespace-stripped line of *stdout*.

    Shared by the REQ-PIPELINE-020 ``mode: stdout`` routing signal and the
    REQ-PIPELINE-034 AC-005 ``outputs.<name>: "stdout"`` value shorthand --
    both read the same single physical line, just for different purposes.
    """
    for line in reversed(stdout.splitlines()):
        stripped = line.strip()
        if stripped:
            return stripped
    return ""


def _match_stdout(cfg: ScriptOutputsConfig, stdout: str, node_id: str) -> str:
    """Resolve a stdout mode output channel (AC-003, AC-005)."""
    last_line = _last_nonempty_stdout_line(stdout)

    if last_line in cfg.map:
        return cfg.map[last_line]
    if cfg.default is not None:
        return cfg.default
    raise NodeExecutionError(
        f"Script node '{node_id}' (mode: stdout): last stdout line {last_line!r} "
        f"did not match any map entry {list(cfg.map.keys())} and no default is configured"
    )


def _match_output_file(
    cfg: ScriptOutputsConfig, node_id: str, output_file_path: Path | None
) -> str:
    """Resolve an output-file mode output channel (AC-008)."""
    if output_file_path is None:
        raise NodeExecutionError(
            f"Script node '{node_id}' (mode: output_file): "
            f"internal error — output file path was not provided to executor"
        )

    try:
        raw_content = output_file_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise NodeExecutionError(
            f"Script node '{node_id}' (mode: output_file): "
            f"output file '{output_file_path}' is missing or unreadable: {exc}"
        ) from exc

    if not raw_content.strip():
        raise NodeExecutionError(
            f"Script node '{node_id}' (mode: output_file): "
            f"output file '{output_file_path}' is empty"
        )

    try:
        document = json.loads(raw_content)
    except json.JSONDecodeError as exc:
        raise NodeExecutionError(
            f"Script node '{node_id}' (mode: output_file): output file contains invalid JSON: {exc}"
        ) from exc

    result = _evaluate_jsonpath(cfg.expression, document)
    if result is None:
        raise NodeExecutionError(
            f"Script node '{node_id}' (mode: output_file): "
            f"JSONPath expression '{cfg.expression}' yielded no result "
            f"against the output file document"
        )

    stringified = json.dumps(result) if not isinstance(result, str) else result

    if stringified in cfg.map:
        return cfg.map[stringified]
    if cfg.default is not None:
        return cfg.default
    raise NodeExecutionError(
        f"Script node '{node_id}' (mode: output_file): "
        f"JSONPath result {stringified!r} did not match any map entry "
        f"{list(cfg.map.keys())} and no default is configured"
    )


def _record_node_run_pid(db_path: "Path | None", node_run_id: "str | None", pid: int) -> None:
    """Persist a freshly spawned node subprocess's OS pid (REQ-PIPELINE-073).

    Called immediately after every real-OS-subprocess node executor spawns
    its process, so an external `pause_node` request can later signal it
    directly with no further engine cooperation. A no-op when either
    `db_path` or `node_run_id` is absent, matching the existing no-op
    convention this module already applies to ephemeral (non-persisted)
    executions elsewhere (see e.g. `_headline_capture`).

    Deliberately a bare `sqlite3.connect()` write, not
    `IdentityStore(db_path).set_node_run_pid(...)`: constructing an
    `IdentityStore` runs its full schema-creation and migration chain, which
    this hot path (once per node subprocess spawn) must not repeat -- by the
    time any node executes, the run's own `IdentityStore` has already
    migrated the real state DB once at startup. A handful of narrow test
    fixtures construct a bare, minimal `node_runs` table directly (skipping
    `IdentityStore` entirely) and so predate the `pid` column; the missing
    column is swallowed rather than raised, since recording the pid is
    best-effort telemetry for an external debug tool, never a precondition
    for the node's own execution.
    """
    if db_path is None or node_run_id is None:
        return
    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
    try:
        conn.execute("UPDATE node_runs SET pid = ? WHERE id = ?", (pid, node_run_id))
        conn.commit()
    except sqlite3.OperationalError:
        pass
    finally:
        conn.close()


def _record_node_run_stall_terminated(db_path: "Path | None", node_run_id: "str | None") -> None:
    """Stamp the node run with the moment the engine ended its stalled agent process.

    Best-effort and bare-connection for the same reasons as
    :func:`_record_node_run_pid`: it must not fail the node, and a minimal test table
    that predates the column is tolerated.
    """
    if db_path is None or node_run_id is None:
        return
    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
    try:
        conn.execute(
            "UPDATE node_runs SET stall_terminated_at = ? WHERE id = ?",
            (now_iso8601(), node_run_id),
        )
        conn.commit()
    except sqlite3.OperationalError:
        pass
    finally:
        conn.close()


async def _stream_script(
    script: str,
    policy: SandboxPolicy,
    run_id: str,
    node_run_id: str,
    registry: StreamRegistry | None,
    workspace_root: Path,
    upstream_input: str | None = None,
    budget: "WallClockBudget | None" = None,
    db_path: "Path | None" = None,
) -> tuple[int, str, str]:
    """Run a shell script inside the sandbox, streaming stdout/stderr per line.

    The script body is untrusted, so it is dispatched through the sandbox
    boundary rather than spawned on the host. An explicit ``/bin/sh -c``
    invocation preserves shell semantics (pipes, redirects) inside the
    sandbox. Each decoded line is emitted to ``registry`` before being appended
    to the collector; chunks are delivered in emission order.

    When ``upstream_input`` is provided, it is written to the subprocess's
    stdin and then stdin is closed. Scripts that don't read stdin are
    unaffected. This matches the Unix idiom of piping upstream output into
    downstream commands without requiring CLI-arg conventions.

    A declared ``invoke.args`` template (REQ-PIPELINE-034 AC-002/AC-003) is
    rendered and folded into ``script`` itself by the caller before this
    function ever sees it -- not passed here as separate argv entries. That
    keeps this function's own contract unchanged (a single shell command
    string) and lets the caller pick the correct placement for each of the
    two ``script:`` forms: appended directly after a resolved file path, or
    injected as ``set --`` positional parameters ahead of an inline body.

    Args:
        workspace_root: Root of the target workspace, forwarded to
            :func:`_sandbox_enforced` (REQ-SECURITY-006).
        budget: Wall-clock budget shared with whatever marks this node's
            human-wait windows. An interactive node passes the budget its
            dialog monitor pauses, so time the script spends blocked on a
            human never counts against its ceiling. `None` for a plain
            (non-interactive) script, which then gets a fresh budget from
            :func:`_guard_wall_clock_excluding_human_waits`.
        db_path: State DB path used to record the spawned subprocess's OS pid
            (REQ-PIPELINE-073) so an external `pause_node` request can signal
            it later, and to watch for that same debug pause (or an
            engine-mediated human wait) so the wall-clock ceiling is
            suspended for as long as it lasts, on both the interactive and
            plain script paths. `None` for an ephemeral (non-persisted)
            execution, which leaves the plain elapsed-time deadline in place.

    Returns:
        Tuple of (returncode, stdout_text, stderr_text).

    Raises:
        SandboxLimitExceeded: If the script exceeds its wall-clock limit.
    """
    proc = await spawn_extension(
        ["/bin/sh", "-c", script],
        policy,
        enforced=_sandbox_enforced(workspace_root),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    if proc.pid is not None:
        _record_node_run_pid(db_path, node_run_id, proc.pid)

    if proc.stdin is not None:
        # A script that does not read stdin (e.g. `echo`) may exit and close
        # its end of the pipe before the parent finishes writing; the write or
        # drain then raises BrokenPipeError/ConnectionResetError. Scripts that
        # ignore stdin are explicitly supported, so treat a closed pipe here as
        # benign rather than failing the node.
        try:
            if upstream_input:
                proc.stdin.write(upstream_input.encode())
                await proc.stdin.drain()
            proc.stdin.close()
        except (BrokenPipeError, ConnectionResetError):
            pass

    stdout_chunks: list[str] = []
    stderr_chunks: list[str] = []

    async def _read(
        stream: asyncio.StreamReader,
        stream_name: str,
        collector: list[str],
    ) -> None:
        while True:
            line = await stream.readline()
            if not line:
                break
            text = line.decode(errors="replace")
            collector.append(text)
            if registry is not None:
                registry.emit(
                    OutputChunk(
                        run_id=run_id,
                        node_run_id=node_run_id,
                        text=text,
                        stream=stream_name,  # type: ignore[arg-type]
                    )
                )

    async def _drain() -> None:
        await asyncio.gather(
            _read(proc.stdout, "stdout", stdout_chunks),
            _read(proc.stderr, "stderr", stderr_chunks),
        )
        await proc.wait()

    await _guard_wall_clock_excluding_human_waits(
        _drain(),
        proc,
        policy.limits,
        db_path=db_path,
        node_run_id=node_run_id,
        budget=budget,
    )
    return exit_code_of(proc), "".join(stdout_chunks), "".join(stderr_chunks)


def _count_human_input_interactions(db_path: Path, node_run_id: str) -> int:
    """Count the human dialogue turns opened for a node run.

    Every ``human_input`` MCP call inserts one ``hitl_items`` row keyed by
    ``node_run_id`` (see ``server/artalized_server/mcp.py::_create_dialog_item``
    and :func:`_insert_dialog_item`), so the row count is the number of
    dialogue turns the agent actually opened during the run.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM hitl_items WHERE node_run_id = ?",
            (node_run_id,),
        ).fetchone()
        return int(row[0])
    finally:
        conn.close()


def _interaction_declared_not_needed(db_path: Path, run_id: str, output_scope: str) -> bool:
    """Whether the node wrote ``INTERACTION_NOT_NEEDED`` as true under its output scope.

    The node's own declared output is the record that its interaction had
    nothing to decide (REQ-EXTENSION-081), read from the same ``run_variables``
    rows ``write_output`` persists.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT value FROM run_variables WHERE run_id = ? AND scope = ? AND key = ?",
            (run_id, output_scope, INTERACTION_NOT_NEEDED_OUTPUT),
        ).fetchone()
    except sqlite3.OperationalError:
        row = None
    finally:
        conn.close()
    return row is not None and str(row[0]).strip().lower() == "true"


def _sum_optional(a: int | None, b: int | None) -> int | None:
    """Sum two optional integers, treating ``None`` as absent rather than 0.

    ``None`` accumulated with ``None`` stays ``None`` (nothing observed yet);
    ``None`` accumulated with a value adopts that value; two values sum.
    """
    if a is None:
        return b
    if b is None:
        return a
    return a + b


def _accumulate_usage(running: NodeUsage, event_usage: NodeUsage) -> NodeUsage:
    """Fold one event's token usage into the running per-node accumulation.

    Token counts sum across events (each ``assistant`` message reports its
    own message's usage, not a running total). ``cost`` and ``served_model``
    are last-value-wins -- the accumulation only ever sees these on the
    terminal result, but the helper stays correct if a future event carries
    them earlier.
    """
    return NodeUsage(
        input_tokens=_sum_optional(running.input_tokens, event_usage.input_tokens),
        output_tokens=_sum_optional(running.output_tokens, event_usage.output_tokens),
        cache_creation_tokens=_sum_optional(
            running.cache_creation_tokens, event_usage.cache_creation_tokens
        ),
        cache_read_tokens=_sum_optional(running.cache_read_tokens, event_usage.cache_read_tokens),
        thinking_tokens=_sum_optional(running.thinking_tokens, event_usage.thinking_tokens),
        cost=event_usage.cost if event_usage.cost is not None else running.cost,
        served_model=(
            event_usage.served_model
            if event_usage.served_model is not None
            else running.served_model
        ),
        toplevel_input_tokens=_sum_optional(
            running.toplevel_input_tokens, event_usage.toplevel_input_tokens
        ),
        toplevel_output_tokens=_sum_optional(
            running.toplevel_output_tokens, event_usage.toplevel_output_tokens
        ),
        toplevel_cost=(
            event_usage.toplevel_cost
            if event_usage.toplevel_cost is not None
            else running.toplevel_cost
        ),
    )


_pending_cache_lapses: dict[str, CacheLapse] = {}
_pending_cache_lapses_lock = threading.Lock()


def register_cache_lapse(node_run_id: str | None, cache_lapse: CacheLapse | None) -> None:
    """Stage a detected cache lapse for the node run's first ledger append.

    The ledger is append-only, so the lapse must land in the INSERT itself.
    :func:`_record_node_run_usage` pops it on the node run's first append, so
    retry attempts of the same node run do not repeat the flag.
    """
    if node_run_id is None or cache_lapse is None:
        return
    with _pending_cache_lapses_lock:
        _pending_cache_lapses[node_run_id] = cache_lapse


def _take_cache_lapse(node_run_id: str) -> CacheLapse | None:
    with _pending_cache_lapses_lock:
        return _pending_cache_lapses.pop(node_run_id, None)


_pending_permission_denials: dict[str, tuple[dict, ...]] = {}
_pending_permission_denials_lock = threading.Lock()


def register_permission_denials(node_run_id: str | None, denials: Sequence[object] | None) -> None:
    """Stage the agent result's ``permission_denials`` for the failure funnel (REQ-PIPELINE-113).

    A denied tool call usually does not fail the node on its own: the agent
    carries on and the node fails later (a missing declared output), so the
    failure text never names the denial. The structured list is staged here,
    keyed by node run, and :func:`take_permission_denials` hands it to the
    terminal-failure classifier. Each invocation replaces the previous list, so
    a retry that was not denied clears the earlier attempt's denials.
    """
    if node_run_id is None:
        return
    entries = tuple(dict(item) for item in (denials or ()) if isinstance(item, dict))
    with _pending_permission_denials_lock:
        if entries:
            _pending_permission_denials[node_run_id] = entries
        else:
            _pending_permission_denials.pop(node_run_id, None)


def take_permission_denials(node_run_id: str | None) -> tuple[dict, ...]:
    """Pop the staged denials for a node run; empty when none were reported."""
    if node_run_id is None:
        return ()
    with _pending_permission_denials_lock:
        return _pending_permission_denials.pop(node_run_id, ())


_conveyed_credentials: dict[str, tuple[str, ...]] = {}
_conveyed_credentials_lock = threading.Lock()


def _register_conveyed_credentials(node_run_id: str | None, names: Iterable[str]) -> None:
    """Stage the names, never the values, of the credentials a node run received.

    Each execution of the node run replaces the previous one's names, so a retry
    that received nothing clears them.
    """
    if node_run_id is None:
        return
    conveyed_names = tuple(names)
    with _conveyed_credentials_lock:
        if conveyed_names:
            _conveyed_credentials[node_run_id] = conveyed_names
        else:
            _conveyed_credentials.pop(node_run_id, None)


def take_conveyed_credentials(node_run_id: str | None) -> tuple[str, ...]:
    """Pop the staged credential names for a node run; empty when none were conveyed."""
    if node_run_id is None:
        return ()
    with _conveyed_credentials_lock:
        return _conveyed_credentials.pop(node_run_id, ())


def _scope_usage(
    store: IdentityStore, usage: NodeUsage, evidence: "InvocationEvidence | None"
) -> ScopedUsage:
    """Split reported usage into this invocation's own and session-cumulative figures."""
    resumed_session_id = evidence.resumed_session_id if evidence is not None else None
    predecessor = (
        store.latest_session_cumulative(resumed_session_id) if resumed_session_id else None
    )
    reported = {
        "input_tokens": usage.input_tokens,
        "output_tokens": usage.output_tokens,
        "cache_creation_tokens": usage.cache_creation_tokens,
        "cache_read_tokens": usage.cache_read_tokens,
        "thinking_tokens": usage.thinking_tokens,
        "cost": usage.cost,
    }
    return split_session_usage(
        reported, resumed=resumed_session_id is not None, predecessor=predecessor
    )


def _session_columns(scoped: ScopedUsage, evidence: "InvocationEvidence | None") -> dict:
    """Return the ledger's session-scope keyword arguments for one invocation."""
    session = scoped.session or {}
    columns = {
        "session_id": evidence.session_id if evidence is not None else None,
        "resumed_session_id": evidence.resumed_session_id if evidence is not None else None,
        "session_input_tokens": session.get("input_tokens"),
        "session_output_tokens": session.get("output_tokens"),
        "session_cache_creation_tokens": session.get("cache_creation_tokens"),
        "session_cache_read_tokens": session.get("cache_read_tokens"),
        "session_thinking_tokens": session.get("thinking_tokens"),
        "session_cost": session.get("cost"),
        "reported_cost_scope": scoped.cost_scope,
    }
    return columns


def _partial_usage(reported: NodeUsage) -> NodeUsage:
    """Return ``reported`` as the usage of a call the engine ended (REQ-BUG-034).

    Every token field the agent did not report is zero, so an ended call is never
    a usage of nothing; the cost is dropped, because it is only ever a figure the
    agent reported with a terminal result and is never estimated.
    """
    return NodeUsage(
        input_tokens=reported.input_tokens or 0,
        output_tokens=reported.output_tokens or 0,
        cache_creation_tokens=reported.cache_creation_tokens or 0,
        cache_read_tokens=reported.cache_read_tokens or 0,
        thinking_tokens=reported.thinking_tokens or 0,
        served_model=reported.served_model,
    )


def _own_usage_only(usage: NodeUsage) -> ScopedUsage:
    """Take ``usage`` as this invocation's own figures, with no session split."""
    return ScopedUsage(
        own={
            "input_tokens": usage.input_tokens,
            "output_tokens": usage.output_tokens,
            "cache_creation_tokens": usage.cache_creation_tokens,
            "cache_read_tokens": usage.cache_read_tokens,
            "thinking_tokens": usage.thinking_tokens,
            "cost": usage.cost,
        },
        session=None,
        cost_scope=SCOPE_OWN,
    )


def _record_node_run_usage(
    db_path: "Path | None",
    run_id: "str | None",
    node_id: "str | None",
    node_run_id: "str | None",
    usage: "NodeUsage | None",
    *,
    invocation_kind: str = "agent_node",
    outcome_status: str = "success",
    turns: "list | None" = None,
    offered_context: "OfferedContext | None" = None,
    evidence: "InvocationEvidence | None" = None,
    partial_cause: "str | None" = None,
) -> None:
    """Append one ledger row for an AI-tool invocation (REQ-PIPELINE-082, AC-001).

    Thin caller of :meth:`IdentityStore.append_invocation_usage` -- the
    ledger is the single source of truth (task-01); this function's job is
    only to translate a captured :class:`NodeUsage` into one append call plus
    the ``node_runs`` derived-cache refresh. A no-op only when ``db_path``,
    ``run_id``, ``node_id``, or ``node_run_id`` is absent, or when the ledger
    table doesn't exist on an older/minimal test DB -- this is best-effort
    telemetry, never a precondition for the node's own execution. ``usage``
    being ``None`` (the AI tool reported nothing at all) still appends a row:
    AC-001 requires every invocation to record its own outcome, and AC-005
    requires that absence to be distinguishable from a measured zero -- it is
    treated as an all-absent :class:`NodeUsage` rather than skipping the
    ledger entirely.

    ``attempt_number`` is never passed here -- the store computes it itself
    from the existing rows for this ``node_run_id`` (task-04), so a retried
    invocation that reuses the same ``node_run_id`` (schema-invalid output,
    review-rejected rerun, watchdog recovery) always lands the next attempt
    number without this caller tracking one. ``invocation_kind`` distinguishes
    those six invocation kinds; ``outcome_status`` defaults to the
    single-attempt success case.

    Both ``sqlite3.OperationalError`` (ledger table absent on an older/minimal
    test DB) and ``sqlite3.IntegrityError`` (the ``node_run_usage`` foreign
    keys reject a ``run_id``/``node_run_id`` that a minimal test DB never
    seeded into ``runs``/``node_runs``) are swallowed here for the same
    reason: this is best-effort telemetry, never a precondition for the
    node's own execution.

    ``evidence`` carries the invocation's command, prompt, instruction text,
    session ids and raw stream (REQ-PIPELINE-111). A resumed invocation's
    session-cumulative figures are split into own and cumulative before the
    append (:mod:`usage_scope`), and the redacted transcript is stored after
    it (:mod:`invocation_transcript`).

    ``partial_cause`` (REQ-BUG-034) marks a row written for a call the engine
    ended, one of :data:`PARTIAL_USAGE_CAUSES`. ``usage`` is then what the agent
    reported up to the end: every token field the agent did not report is a
    measured zero rather than absent, the reported cost stays absent (it is never
    estimated), and the figures are this invocation's own -- they come from the
    turns of its stream, never from a session-cumulative total, so no session
    split applies.
    """
    if db_path is None or run_id is None or node_id is None or node_run_id is None:
        return
    if usage is None:
        usage = NodeUsage()
    if partial_cause is not None:
        usage = _partial_usage(usage)
    cache_lapse = _take_cache_lapse(node_run_id)
    store = IdentityStore(db_path)
    try:
        scoped = (
            _own_usage_only(usage)
            if partial_cause is not None
            else _scope_usage(store, usage, evidence)
        )
        usage_id = store.append_invocation_usage(
            cache_lapse=cache_lapse,
            run_id=run_id,
            node_run_id=node_run_id,
            node_id=node_id,
            invocation_kind=invocation_kind,
            outcome_status=outcome_status,
            usage_reported=usage.usage_reported,
            usage_input_tokens=scoped.own["input_tokens"],
            usage_output_tokens=scoped.own["output_tokens"],
            usage_cache_creation_tokens=scoped.own["cache_creation_tokens"],
            usage_cache_read_tokens=scoped.own["cache_read_tokens"],
            usage_thinking_tokens=scoped.own["thinking_tokens"],
            reported_cost=scoped.own["cost"],
            served_model=usage.served_model,
            toplevel_input_tokens=usage.toplevel_input_tokens,
            toplevel_output_tokens=usage.toplevel_output_tokens,
            toplevel_cost=usage.toplevel_cost,
            usage_partial=partial_cause is not None,
            partial_cause=partial_cause,
            **_session_columns(scoped, evidence),
        )
        store.refresh_node_run_usage_cache(node_run_id)
        if turns:
            store.append_turns_for_usage(usage_id, turns)
        # REQ-PLATFORM-062: one offered-context row per attempt; an invocation
        # whose assistant reported nothing is recorded as `unreported`.
        store.record_offered_context(
            usage_id, offered_context if offered_context is not None else OfferedContext()
        )
        if evidence is not None:
            store.record_invocation_transcript(usage_id, *transcript_record(evidence))
    except (sqlite3.OperationalError, sqlite3.IntegrityError):
        pass


# Minimum interval between throttled live usage writes during a streaming
# node's execution (task-02): a chatty node must not write to the DB on
# every stream line, only at most once per this debounce window.
_USAGE_LIVE_WRITE_DEBOUNCE_SECONDS = 1.0


def _wire_chunk(kind: str, text: str) -> str:
    """Return the on-the-wire chunk text for a rendered ``(kind, text)`` pair.

    Thinking chunks carry :data:`_THINKING_CHUNK_PREFIX` so downstream consumers
    (the run monitor's thread view) can render them as a distinct segment rather
    than folding reasoning into the flat output log. All other kinds pass through
    verbatim.
    """
    if kind == "thinking":
        return f"{_THINKING_CHUNK_PREFIX}{text}"
    return text


class _ChunkSink:
    """Persists incremental output chunks for one node run.

    Wraps the IdentityStore append call so the streaming executor stays
    agnostic of ordinal bookkeeping. Persistence failures are swallowed with a
    stderr warning so a DB hiccup never aborts a live agent run
    (Headless-First: streaming is additive visibility).

    The ``seq`` ordinal is allocated atomically inside the store's write
    transaction (``seq=None``): the AC-008 retry loop reuses the same
    ``node_run_id`` across attempts (bug-012), and the runtime headline
    tailer appends to the same node run concurrently with the agent's
    streamed stdout — a locally tracked counter would collide under the
    ``UNIQUE(node_run_id, seq)`` constraint in both cases.
    """

    def __init__(self, store: IdentityStore, run_id: str, node_run_id: str) -> None:
        self._store = store
        self._run_id = run_id
        self._node_run_id = node_run_id

    def append(self, content: str, stream: str = "stdout") -> None:
        try:
            self._store.append_output_chunk(
                self._node_run_id, self._run_id, None, content, stream=stream
            )
        except Exception as exc:  # pragma: no cover - defensive
            print(
                f"warning: failed to persist output chunk for node run {self._node_run_id}: {exc}",
                file=sys.stderr,
            )


def _emit_and_persist(
    text: str,
    registry: StreamRegistry | None,
    chunk_sink: "_ChunkSink | None",
    run_id: str,
    node_run_id: str,
    stream: str = "stdout",
) -> None:
    """Emit a rendered chunk to the live registry and persist it for replay."""
    if registry is not None:
        registry.emit(
            OutputChunk(
                run_id=run_id,
                node_run_id=node_run_id,
                text=text,
                stream=stream,  # type: ignore[arg-type]
            )
        )
    if chunk_sink is not None:
        chunk_sink.append(text, stream=stream)


# Environment variable through which a genuinely-executed node receives the
# path of its runtime headline file. Appending a line to this file emits a
# concise progress headline on the node's output chunk channel (stream
# 'headline'), wire-identical to a declarative `headline:` field. The engine
# tails the file for the duration of the node's execution.
HEADLINE_FILE_ENV_VAR = "ARTALIZED_HEADLINE_FILE"

# How often the headline tailer polls its file for appended lines. Headlines
# are human-paced progress updates; sub-second latency is ample.
_HEADLINE_POLL_INTERVAL_SECONDS = 0.25


class _HeadlineTailer:
    """Tails a node's runtime headline file, emitting appended lines as chunks.

    The node's subprocess appends complete lines to the file the engine
    exposes via ``ARTALIZED_HEADLINE_FILE``; a daemon polling thread persists
    each new non-empty line as a ``headline`` output chunk (and emits it to
    the live registry) so the row is wire-identical to a declarative
    ``headline:`` emission. ``stop()`` performs a final drain so lines written
    just before process exit are never lost, then removes the temp file.
    """

    def __init__(
        self,
        store: IdentityStore,
        run_id: str,
        node_run_id: str,
        registry: StreamRegistry | None = None,
    ) -> None:
        headline_fd, headline_path = tempfile.mkstemp(suffix=".txt", prefix="artalized_headline_")
        os.close(headline_fd)
        self.path = Path(headline_path)
        self._sink = _ChunkSink(store, run_id, node_run_id)
        self._registry = registry
        self._run_id = run_id
        self._node_run_id = node_run_id
        self._offset = 0
        self._partial = ""
        self._stop_event = threading.Event()
        self._thread = threading.Thread(
            target=self._poll_loop, name="artalized-headline-tailer", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._thread.join(timeout=5.0)
        # Final drain: pick up lines appended after the last poll. A trailing
        # partial line (no newline before exit) still counts as a headline.
        self._drain()
        if self._partial.strip():
            self._emit(self._partial.strip())
            self._partial = ""
        try:
            self.path.unlink(missing_ok=True)
        except OSError:
            pass

    def _poll_loop(self) -> None:
        while not self._stop_event.wait(_HEADLINE_POLL_INTERVAL_SECONDS):
            self._drain()

    def _drain(self) -> None:
        try:
            with open(self.path, "r", encoding="utf-8", errors="replace") as f:
                f.seek(self._offset)
                new_text = f.read()
                self._offset = f.tell()
        except OSError:
            return
        if not new_text:
            return
        buffered = self._partial + new_text
        lines = buffered.split("\n")
        self._partial = lines.pop()
        for line in lines:
            stripped = line.strip()
            if stripped:
                self._emit(stripped)

    def _emit(self, text: str) -> None:
        _emit_and_persist(
            text,
            self._registry,
            self._sink,
            self._run_id,
            self._node_run_id,
            stream="headline",
        )


def _headline_channel_paths(
    headline_env: "dict[str, str] | None",
) -> "tuple[Path, ...]":
    """Return the headline file as a writable sandbox endpoint, if one exists.

    The headline file is an engine-owned channel living outside the workspace
    (a system temp file), so — exactly like the routed output file — it must be
    granted explicitly or the confined subprocess cannot append to it and every
    runtime headline is silently lost.
    """
    if not headline_env:
        return ()
    return (Path(headline_env[HEADLINE_FILE_ENV_VAR]),)


@contextlib.contextmanager
def _headline_capture(
    run_id: str | None,
    node_run_id: str | None,
    registry: StreamRegistry | None,
    db_path: Path | None,
):
    """Expose a runtime headline file for one node execution, tailing it.

    Yields ``{ARTALIZED_HEADLINE_FILE: <path>}`` for the caller to merge into
    the subprocess environment, or ``None`` when the run is not persisted
    (missing ``run_id``/``node_run_id``/``db_path``) — an un-persisted run has
    no chunk channel to emit on, so the variable is simply not injected.
    """
    if run_id is None or node_run_id is None or db_path is None:
        yield None
        return
    tailer = _HeadlineTailer(IdentityStore(db_path), run_id, node_run_id, registry)
    tailer.start()
    try:
        yield {HEADLINE_FILE_ENV_VAR: str(tailer.path)}
    finally:
        tailer.stop()


def _resolve_mock_workflow(workspace_root: Path, skill: str, own_pack: str | None) -> "Path | None":
    """Return the mock workflow a ``mock:<name>`` skill resolves to, or None.

    ``own_pack`` -- the node's own resolved pack (REQ-PLATFORM-046) -- is the
    implicit pack a bare mock-workflow name resolves against. None when the
    reference is not a mock skill or no layer holds the file. The caller then
    omits the explicit path and lets the mock agent report the missing
    workflow itself, which is the same failure an operator sees today.
    """
    try:
        pack, workflow_name = parse_pack_workflow(skill)
    except BindingValidationError:
        return None
    if pack != "mock":
        return None
    return mock_workflow_path(workspace_root, workflow_name, own_pack)


def _resolve_script_command(script: str, workspace_root: Path) -> "tuple[str, Path | None]":
    """Rebase a file-reference ``script:`` to the absolute path that answers it.

    A ``script`` node's ``script:`` field is either an inline shell body
    (``echo ...``, a multi-line block, a pipe chain), a relative reference to
    an executable script file that lives under the definition root — e.g. a
    demo script ``demo/scripts/x.py`` — or a pack address naming a pack script
    by pack name and file, e.g.
    ``git-ops:nodes/git-commit/scripts/check-preconditions.sh``.

    A pack address resolves the same way whichever layer holds the file: the
    workspace's authored directory first, then its fetched directory, then --
    for a first-party pack -- the platform pack source. The pipeline author
    writes one address and never has to know which kind of pack ships the
    script, or where that pack's directory currently sits.

    Pipeline definitions (including their script files) resolve from the owning
    registered workspace, while the subprocess CWD is the caller's ``exec_cwd``
    (worktree) so the script's git/file actions land there. A relative file
    reference must therefore be rebased to its absolute path *before* the
    ``/bin/sh -c`` command is built — otherwise the shell resolves it against
    the worktree, where gitignored pack scripts do not exist (the git-commit
    prefab path fails from a worktree, bug-002). Inline bodies (no matching
    file in any layer) are returned unchanged and keep running relative to
    ``exec_cwd``.

    A long inline multi-line body can contain a ``/``-delimited substring
    longer than the filesystem's ``NAME_MAX`` (e.g. embedded JSON content).
    ``Path.is_file()`` raises ``OSError`` (``ENAMETOOLONG``) on such a
    candidate instead of returning ``False``. Any ``OSError`` from the probe
    is treated the same as "not a file reference" — the safe default for an
    inline script body (bug-003).

    Returns:
        Tuple of the shell command to run and the resolved script file, or
        ``None`` for an inline body. The path is returned rather than re-derived
        because the sandbox policy needs it to grant a platform-resolved script
        the read access its own pack directory requires.
    """
    try:
        resolved = resolve_pack_address(workspace_root, script)
    except OSError:
        resolved = None
    if resolved is None or not resolved.is_file():
        return script, None
    return shlex.quote(str(resolved.resolve())), resolved.resolve()


# The exact input-decode snippet the (now-deleted) generated shims used to
# carry (`tools/generate_pipeline_from_manifest.py::_render_input_decode_lines`),
# reimplemented here as the engine's own runtime equivalent for a
# ``command:`` script node (REQ-EXTENSION-027 AC-003). Kept byte-identical
# in behaviour: one shell variable per resolved input key, upper-cased, from
# the JSON object the engine writes to the node's stdin -- the legacy
# single-upstream passthrough (raw text, not JSON) decodes to nothing here,
# same as it always has, rather than raising on non-JSON stdin.


def _build_command_node_script(
    command: str,
    declared_outputs: tuple[str, ...],
    passthrough_stdout: bool = False,
) -> str:
    """Return the shell body that runs ``command`` as a ``command:`` script node.

    The decode and output-parse conventions live in
    :mod:`command_node_shim`, which the projection generator
    (``tools/flat_wrappers.py::render_command_wrapper``) imports
    too, so the engine's ``command:`` path and the generated wrapper cannot
    drift apart: export the node's resolved inputs into the environment,
    run the command, and when the node declares typed ``outputs:``
    (``declared_outputs``), parse the command's stdout as ``NAME=VALUE``
    lines and write only the keys actually produced, as JSON, to
    ``$ARTALIZED_OUTPUT_FILE`` (REQ-PIPELINE-034 AC-004) -- an absent
    declared key stays absent so ``required:`` can still fail. A node whose
    only outputs use the ``outputs.<name>: "stdout"`` shorthand
    (``passthrough_stdout``) runs the command with its stdout untouched,
    since that last line *is* the declared channel. A node with no declared
    outputs sends the command's own output to stderr and lets a non-zero
    exit fail the node directly, keeping stdout clean.

    The engine dispatches every ``script`` node's body through ``/bin/sh -c``
    (``_stream_script``), not as its own executable file the way a generated
    shim was, so this body is kept POSIX ``sh``-portable: ``set -eu``, not
    the bash-only ``set -o pipefail`` a generated shim's own ``#!/usr/bin/env
    bash`` shebang could rely on.
    """
    lines = ["set -eu", "", command_node_shim.INPUT_DECODE, ""]
    if declared_outputs:
        lines += [
            'diagnostics="$(mktemp)"',
            f'if ! emitted="$({command} 2>"$diagnostics")"; then',
            # The command's own diagnostics are held until failure, so a
            # typed-output node keeps stdout clean on success -- the engine
            # parses stdout as this node's output JSON.
            "  printf '%s\\n' \"$emitted\" >&2",
            '  cat "$diagnostics" >&2',
            '  rm -f "$diagnostics"',
            "  exit 1",
            "fi",
            'rm -f "$diagnostics"',
            "",
            *command_node_shim.OUTPUT_PARSE_LINES,
            command_node_shim.output_parse_invocation(declared_outputs),
        ]
    elif passthrough_stdout:
        lines.append(command)
    else:
        lines.append(f"{command} >&2")
    return "\n".join(lines) + "\n"


# The environment channel carries one variable per resolved input, and a single
# variable's value must stay well below the platform's exec() argv+envp budget
# (Linux ARG_MAX is commonly ~2 MiB, shared across every variable and argument
# -- and, under the extension sandbox, also shared with `bwrap`'s own
# substantial argv of per-path bind-mount flags, which eats further into that
# budget before the script's own process ever execs). This is a conservative
# per-variable ceiling -- generous for the identifiers, flags and short scalars
# scripts normally receive, small enough to leave ample headroom for the rest
# of the process environment and the sandbox's own argv -- not a literal OS
# constant (the OS enforces no single-variable limit, only a combined one).
# REQ-BUG-032: the ceiling governs only the environment channel. A value above
# it is left out of the environment and reaches the script whole through
# ``$ARTALIZED_INPUT_FILE`` and stdin, which have no such limit.
_ENV_VAR_MAX_BYTES = 16_384  # 16 KiB

#: Names the inputs the engine left out of the environment channel, comma-separated.
#: Unset when none was left out, so a script can tell an omitted value from an empty one.
INPUT_OMITTED_ENV_VAR = "ARTALIZED_INPUT_OMITTED"

# The engine owns the variable above, so an input named after it cannot have its own
# ``ARTALIZED_INPUT_<name>`` variable: it is delivered through the input file and stdin and is
# listed as omitted like an oversize one.
_RESERVED_INPUT_NAME = INPUT_OMITTED_ENV_VAR.removeprefix("ARTALIZED_INPUT_")


def _omitted_inputs(resolved_inputs: dict[str, str]) -> dict[str, int]:
    """Return the UTF-8 size of every resolved input that gets no environment variable.

    An input is left out when its encoding exceeds the per-variable ceiling or when its
    name is the reserved one the engine's own omission variable uses.
    """
    sizes = {name: len(value.encode("utf-8")) for name, value in resolved_inputs.items()}
    return {
        name: size
        for name, size in sizes.items()
        if size > _ENV_VAR_MAX_BYTES or name == _RESERVED_INPUT_NAME
    }


def _build_input_channel_env(resolved_inputs: dict[str, str]) -> dict[str, str]:
    """Build the ``ARTALIZED_INPUT_<name>`` env vars for a node invocation
    (REQ-PIPELINE-034 AC-001).

    One env var per resolved input scalar, named after the input verbatim
    (``ARTALIZED_INPUT_<name>``). A value whose UTF-8 encoding exceeds
    :data:`_ENV_VAR_MAX_BYTES` gets no variable: it is named in
    :data:`INPUT_OMITTED_ENV_VAR` instead and still reaches the script whole
    through ``$ARTALIZED_INPUT_FILE`` and stdin (REQ-BUG-032, which supersedes
    REQ-PIPELINE-034 AC-007's refusal). Nothing is truncated and nothing raises
    on the size of an input.

    Args:
        resolved_inputs: The node's fully resolved ``input:`` map.

    Returns:
        Mapping of ``ARTALIZED_INPUT_<name>`` -> value for every input at or
        under the ceiling, plus :data:`INPUT_OMITTED_ENV_VAR` when any input was
        left out.
    """
    omitted = _omitted_inputs(resolved_inputs)
    env = {
        f"ARTALIZED_INPUT_{name}": value
        for name, value in resolved_inputs.items()
        if name not in omitted
    }
    if omitted:
        env[INPUT_OMITTED_ENV_VAR] = ",".join(omitted)
    return env


def _report_omitted_inputs(
    node_id: str,
    omitted: dict[str, int],
    *,
    registry: StreamRegistry | None,
    run_id: "str | None",
    node_run_id: "str | None",
    db_path: "Path | None",
) -> None:
    """Say on the node's own stderr stream which inputs skipped the environment.

    The notice names each omitted input and its size in bytes. It is emitted
    live and persisted with the node run's output chunks, so the node detail
    shows it after the run; it is information, never a failure.
    """
    if not omitted or not run_id or not node_run_id:
        return
    listing = ", ".join(f"'{name}' ({size} bytes)" for name, size in omitted.items())
    notice = (
        f"notice: node '{node_id}' has inputs without an ARTALIZED_INPUT_<name> variable "
        f"(above the {_ENV_VAR_MAX_BYTES}-byte environment-variable ceiling, or named "
        f"{_RESERVED_INPUT_NAME}): {listing}; they are delivered whole through "
        f"$ARTALIZED_INPUT_FILE and stdin and named in ${INPUT_OMITTED_ENV_VAR}\n"
    )
    chunk_sink = (
        _ChunkSink(IdentityStore(db_path), run_id, node_run_id) if db_path is not None else None
    )
    _emit_and_persist(notice, registry, chunk_sink, run_id, node_run_id, stream="stderr")


def build_reported_input_channel_env(
    node_id: str,
    resolved_inputs: dict[str, str],
    *,
    registry: StreamRegistry | None,
    run_id: "str | None",
    node_run_id: "str | None",
    db_path: "Path | None",
) -> dict[str, str]:
    """Build the environment input channel and report what it left out.

    The one entry point of every node type that receives the environment input
    channel, so the omission and the notice of it cannot be separated: a node
    whose environment omits an input always says so on its own stream.
    """
    _report_omitted_inputs(
        node_id,
        _omitted_inputs(resolved_inputs),
        registry=registry,
        run_id=run_id,
        node_run_id=node_run_id,
        db_path=db_path,
    )
    return _build_input_channel_env(resolved_inputs)


def _write_input_file(resolved_inputs: dict[str, str]) -> Path:
    """Write the full resolved input map as JSON to a fresh temp file and
    return its path (REQ-PIPELINE-034 AC-001, the ``$ARTALIZED_INPUT_FILE``
    channel)."""
    fd, path_str = tempfile.mkstemp(suffix=".json", prefix="artalized_input_")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(resolved_inputs, fh)
    return Path(path_str)


_INVOKE_LIST_ARG_RE = re.compile(r"^\{([A-Za-z_][A-Za-z0-9_]*)\[\*\]\}$")
_INVOKE_SCALAR_TOKEN_RE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _invoke_list_value(name: str, resolved_inputs: dict[str, str], node_id: str) -> list[str]:
    """Resolve a ``{name[*]}`` list-expansion placeholder to its elements.

    A resolved input is always a string (REQ-PIPELINE-028); a list-typed
    value crosses the resolution boundary JSON-encoded, matching the
    convention used elsewhere for non-scalar resolved values. Decodes that
    JSON array here for the list-expansion form.

    Raises:
        NodeExecutionError: When the named input is missing, or is not a
            JSON-encoded list.
    """
    if name not in resolved_inputs:
        raise NodeExecutionError(
            f"Script node '{node_id}': 'invoke.args' references "
            f"'{{{name}[*]}}' but no resolved input named '{name}' exists"
        )
    raw_value = resolved_inputs[name]
    try:
        decoded = json.loads(raw_value)
    except json.JSONDecodeError:
        decoded = None
    if not isinstance(decoded, list):
        raise NodeExecutionError(
            f"Script node '{node_id}': 'invoke.args' references "
            f"'{{{name}[*]}}' but resolved input '{name}' is not a JSON "
            f"list; got {raw_value!r}"
        )
    return [item if isinstance(item, str) else json.dumps(item) for item in decoded]


def _invoke_scalar_value(name: str, resolved_inputs: dict[str, str], node_id: str) -> str:
    """Resolve a ``{name}`` scalar-interpolation placeholder to its value."""
    if name not in resolved_inputs:
        raise NodeExecutionError(
            f"Script node '{node_id}': 'invoke.args' references '{{{name}}}' "
            f"but no resolved input named '{name}' exists"
        )
    return resolved_inputs[name]


def render_invoke_args(
    templates: list[str], resolved_inputs: dict[str, str], node_id: str
) -> list[str]:
    """Render an ``invoke.args`` template list against the resolved input map
    (REQ-PIPELINE-034 AC-002/AC-003).

    Each template is one of:
    - A literal string (no ``{...}`` placeholder): passed through unchanged.
    - A string containing one or more ``{name}`` tokens: each is substituted
      with the named resolved input's scalar value.
    - A string that is *exactly* ``{name[*]}``: list-expansion. The named
      input is decoded as a JSON list and expanded into repeated argument
      pairs -- when the immediately preceding template in ``templates`` is a
      bare literal (no placeholder at all, the "surrounding flag"), that flag
      is repeated once per element; otherwise the elements are appended on
      their own with no repeated flag.

    Args:
        templates: The node's ``invoke.args`` template strings, in order.
        resolved_inputs: The node's fully resolved ``input:`` map.
        node_id: Node identifier used in error messages.

    Returns:
        The rendered argument list, appended after the script path.

    Raises:
        NodeExecutionError: When a referenced input is missing, or a
            ``{name[*]}`` placeholder's input is not a JSON list.
    """
    rendered: list[str] = []
    for index, template in enumerate(templates):
        list_match = _INVOKE_LIST_ARG_RE.match(template)
        if list_match is None:
            rendered.append(
                _INVOKE_SCALAR_TOKEN_RE.sub(
                    lambda m: _invoke_scalar_value(m.group(1), resolved_inputs, node_id),
                    template,
                )
            )
            continue
        values = _invoke_list_value(list_match.group(1), resolved_inputs, node_id)
        preceding = templates[index - 1] if index > 0 else None
        is_literal_flag = preceding is not None and "{" not in preceding
        if is_literal_flag and rendered and rendered[-1] == preceding:
            # The preceding template's own iteration already appended the
            # flag once (as a plain literal); repeat it once per element
            # instead of leaving a single unpaired flag in front of the list.
            rendered.pop()
            for value in values:
                rendered.append(preceding)
                rendered.append(value)
        else:
            rendered.extend(values)
    return rendered


def _finalize_script_output_text(node: PipelineNode, output_file_path: Path, stdout: str) -> str:
    """Return the text the engine should parse as a script node's captured
    output, honoring the REQ-PIPELINE-034 AC-004/AC-005 output-file + stdout
    conventions.

    Only meaningful for a node declaring typed outputs (``output_schema`` or
    ``stdout_output_keys``) and no ``outputs_config`` routing -- the caller
    checks that precondition. Reads ``$ARTALIZED_OUTPUT_FILE`` (AC-004);
    merges in each ``stdout_output_keys`` entry's value, sourced from the last
    non-empty stripped stdout line (AC-005). A file that is empty/absent or
    not a JSON object is returned unchanged so the engine's own
    ``_parse_captured_outputs``/``validate_outputs`` produce the identical
    structured error it always has for those cases; the merge is skipped in
    that case rather than duplicated here.
    """
    try:
        file_text = output_file_path.read_text(encoding="utf-8")
    except OSError:
        file_text = ""
    if not node.stdout_output_keys:
        return file_text
    base: dict[str, object] = {}
    if file_text.strip():
        try:
            parsed = json.loads(file_text)
        except json.JSONDecodeError:
            return file_text  # let the engine raise its own JSON error
        if not isinstance(parsed, dict):
            return file_text  # let the engine raise its own "not an object" error
        base = parsed
    last_line = _last_nonempty_stdout_line(stdout)
    for key in node.stdout_output_keys:
        base[key] = last_line
    return json.dumps(base)


def _capture_script_snapshot(
    db_path: "Path | None",
    node_run_id: "str | None",
    node: PipelineNode,
    rendered_args: "list[str] | None",
    resolved_inputs: dict[str, str],
) -> None:
    """Record a script node's rendered invocation as its replay snapshot prompt (REQ-PIPELINE-108).

    The invocation is the script reference, the argv rendered from `invoke.args`
    and the names (never the values) of the resolved input channels; the values
    stay in the variable store, where the snapshot references them.
    """
    if db_path is None or node_run_id is None:
        return
    invocation = {
        "script": node.script if node.script is not None else node.command,
        "args": rendered_args or [],
        "input_names": sorted(resolved_inputs),
    }
    capture_parts(db_path, node_run_id, {"rendered_prompt": json.dumps(invocation)})


def _declared_generated_executables(node: PipelineNode) -> tuple[str, ...]:
    """The executable names *node* requests beyond the platform allowlist, in declared order."""
    if node.capabilities is None:
        return ()
    return tuple(
        name for name in node.capabilities.executables if name not in NODE_EXECUTABLE_ALLOWLIST
    )


def _policy_with_granted_generated_executables(
    node: PipelineNode,
    policy: CapabilityPolicy,
    *,
    db_path: "Path | None",
    pipeline_pack: "str | None",
) -> CapabilityPolicy:
    """Admit the generating extension's declared executables only for an exactly granted pack.

    The grant is matched against the node's own generated pack with no unqualified or
    extension-level fallback, so a grant never carries over to another pack. A node that
    requests only allowlisted names is untouched.

    Raises:
        NodeExecutionError: Naming the executable, the pack and the grant command, when
            the pack holds no exact grant.
    """
    declared = _declared_generated_executables(node)
    if not declared:
        return policy
    pack = pipeline_pack or _NO_PACK
    if pipeline_pack is None or not pack_holds_exact_capability(
        db_path, pack, GENERATED_EXECUTABLES_CAPABILITY
    ):
        raise NodeExecutionError(
            f"Script node '{node.id}' declares the executable "
            f"{', '.join(repr(name) for name in declared)} for the generated pack "
            f"{pack!r}, which holds no generated_executables grant. "
            "Grant it to exactly that pack: "
            f"`artalized pack grant --capability {GENERATED_EXECUTABLES_CAPABILITY} "
            f"--pack {shlex.quote(pack)}`"
        )
    return replace(policy, allowed_executables=policy.allowed_executables | frozenset(declared))


def convey_script_capabilities(
    node: PipelineNode,
    *,
    db_path: "Path | None",
    pipeline_pack: "str | None",
    host_credentials: "Mapping[str, HostCredentialResolver] | None" = None,
    workspace_root: "Path | None" = None,
    repository_access: "RepositoryAccess | None" = None,
) -> ConveyedCapabilities:
    """Return what a ``script`` node's declaration is granted.

    The one derivation for both the run and the startup import probe, so the probe
    sees the executables the node will run with.

    Raises:
        NodeExecutionError: The node declares generated-pack executables whose pack holds
            no exact grant.
        ValueError: The operator's capability policy is invalid.
    """
    return convey(
        node.capabilities,
        _policy_with_granted_generated_executables(
            node, load_capability_policy(), db_path=db_path, pipeline_pack=pipeline_pack
        ),
        host_credentials=host_credentials,
        workspace_root=workspace_root,
        repository_access=repository_access,
    )


def execute_script_node(
    node: PipelineNode,
    workspace_root: Path,
    run_id: str | None = None,
    node_run_id: str | None = None,
    registry: StreamRegistry | None = None,
    upstream_input: str | None = None,
    db_path: Path | None = None,
    output_sink: dict[str, str] | None = None,
    exec_root: Path | None = None,
    pipeline_pack: str | None = None,
    resolved_inputs: dict[str, str] | None = None,
    pipeline_id: str | None = None,
    wall_clock_seconds: float | None = None,
    stream_capture: dict[str, str] | None = None,
    extra_environment: dict[str, str] | None = None,
    repository_access: "RepositoryAccess | None" = None,
    retry_budget_run_id: str | None = None,
) -> str:
    """Execute a ``script`` node using asyncio subprocess with optional output streaming.

    Runs the node's declared shell script via ``asyncio.create_subprocess_exec``
    so that stdout/stderr lines are available incrementally. When ``registry``
    is provided, each line is delivered to registered subscribers before the
    function returns.

    When ``node.interactive`` is ``True`` and ``db_path`` is provided, the
    engine creates a temp dialog directory, passes its path to the script via
    the ``ARTALIZED_DIALOG_DIR`` environment variable, and concurrently
    monitors for ``request.json`` files. Each request creates a
    ``hitl_items`` row and blocks the script until the human responds
    (REQ-PIPELINE-027 AC-002).

    REQ-PIPELINE-034 AC-001: three invocation channels are always available,
    independent of ``outputs_config``/``outputs:`` -- ``ARTALIZED_INPUT_<name>``
    env vars (one per ``resolved_inputs`` scalar), the full resolved input map
    as JSON at ``$ARTALIZED_INPUT_FILE``, and an empty ``$ARTALIZED_OUTPUT_FILE``
    path for the script to write. When ``node.invoke_config`` is set, its
    ``args`` template is rendered against ``resolved_inputs`` and appended
    after the script path (AC-002/AC-003).

    When ``node.outputs_config`` is set, the engine evaluates the configured
    routing mode after the script terminates and returns the matched output
    channel name (branch key) instead of the combined stdout+stderr text.
    Non-zero exit codes are not treated as errors in this case — the routing
    mode determines success/failure semantics. Otherwise, when the node
    declares typed outputs (``output_schema`` and/or ``stdout_output_keys``)
    and exits 0, the returned text is the ``$ARTALIZED_OUTPUT_FILE`` JSON
    payload merged with any ``"stdout"``-shorthand values (AC-004/AC-005), for
    the engine's schema validation to consume.

    Args:
        node: The pipeline node to execute. Must have ``type == script``.
        workspace_root: Working directory for the script process.
        run_id: UUIDv7 run identifier for chunk tagging. Generated if absent.
        node_run_id: UUIDv7 node-run identifier for chunk tagging. Generated if absent.
        registry: Optional stream registry; when provided, chunks are emitted
            to all subscribers registered for the (run_id, node_run_id) pair.
        upstream_input: Resolved upstream node output piped into the
            script's stdin. Scripts that ignore stdin are unaffected.
        db_path: SQLite state DB path for dialog-channel pause/resume. Required
            when ``node.interactive`` is ``True``; ignored for non-interactive
            scripts.
        pipeline_pack: The pipeline's own owning pack (``PipelineConfig.pack``),
            used only as the ``PACK_ROOT_ENV_VAR`` fallback for a ``command:``
            node (see below) -- a ``script:`` reference already names its own
            pack in its address and never needs this.
        resolved_inputs: The node's fully resolved ``input:`` map (REQ-PIPELINE-028),
            the source for every REQ-PIPELINE-034 invocation channel. Treated as
            empty when omitted, e.g. a node with no ``input:`` block declared.
        wall_clock_seconds: Replaces the operator's wall-clock ceiling for this one
            execution (the state probe, REQ-PIPELINE-136, takes its own limit).
        stream_capture: When given, receives the script's separate ``stdout`` and
            ``stderr`` and its exit code (``returncode``) before the outcome is
            decided, whatever the outcome, so a caller can read a clean stdout.
        extra_environment: Variables added to the script's environment beside the
            engine's own channel endpoints.
        retry_budget_run_id: The run whose bounded-retry budget this run spends;
            ``run_id`` itself when absent.

    Returns:
        Combined stdout+stderr output from the script; the matched output
        channel name when ``node.outputs_config`` is configured; or the typed
        captured-outputs JSON when the node declares typed outputs.

    Raises:
        NodeExecutionError: If the script exits with a non-zero exit code
            (only when no ``outputs_config`` is set), or if output routing fails
            to find a match and no default is declared.
    """
    assert node.script is not None or node.command is not None
    effective_run_id = run_id or new_run_id()
    effective_node_run_id = node_run_id or new_node_run_id()
    effective_inputs = resolved_inputs or {}
    invoke_config: InvokeConfig | None = node.invoke_config
    # ``workspace_root`` stays the definition root (the interactive path looks
    # up the pipeline_id by workspace_path); ``exec_root`` sets the subprocess
    # CWD so a terminal-triggered run acts on the caller's worktree.
    exec_cwd = exec_root if exec_root is not None else workspace_root
    # A ``command:`` node names a command directly (REQ-EXTENSION-027
    # AC-003) rather than a pack-shipped shim; it is resolved the same way a
    # ``script:`` file reference is (pack address, or a relative path rebased
    # off the definition root).
    script_source = node.script if node.script is not None else node.command
    # Decouple script-file resolution from the subprocess CWD: a relative
    # file-reference ``script:``/``command:`` is rebased to its absolute
    # definition-root path so it is found regardless of ``exec_cwd``
    # (bug-002); inline bodies are returned unchanged and still run relative
    # to ``exec_cwd``.
    effective_script, resolved_script_path = _resolve_script_command(script_source, workspace_root)
    # REQ-PIPELINE-097: a run-scoped patched copy of this node's own script
    # shadows the installed file. Only a ``script:`` file reference has a file
    # to shadow (an inline body or ``command:`` never resolved to one), so the
    # shadow applies exactly when the installed address resolved to a file.
    patched_script = overlay_script_path() or overlay_own_file_path()
    if patched_script is not None and node.command is None and resolved_script_path is not None:
        resolved_script_path = patched_script.resolve()
        effective_script = shlex.quote(str(resolved_script_path))
    platform_paths: tuple[Path, ...] = ()
    if node.interpreter is ScriptInterpreter.PLATFORM:
        if node.command is not None or resolved_script_path is None:
            raise NodeExecutionError(
                f"Script node '{node.id}': 'interpreter: platform' needs a script file, "
                f"and '{script_source}' is not one"
            )
        platform_paths = _platform_interpreter_paths(node.id)
        effective_script = f"{shlex.quote(sys.executable)} {effective_script}"
    if node.command is not None:
        # Wrap the resolved command the way the (now-deleted) generated shim
        # used to: decode the node's resolved inputs into the environment,
        # run the command, and turn its declared ``NAME=VALUE`` stdout into
        # the node's output-file JSON (only the keys the command actually
        # emitted -- an absent declared key stays absent so ``required:``
        # can still fail). Keys using the ``"stdout"`` shorthand are the
        # runner's own to source from the last stdout line, so they are not
        # handed to the NAME=VALUE parse.
        name_value_outputs = tuple(
            key for key in node.output_schema if key not in node.stdout_output_keys
        )
        effective_script = _build_command_node_script(
            effective_script,
            name_value_outputs,
            passthrough_stdout=bool(node.stdout_output_keys),
        )

    rendered_args: list[str] | None = None
    if invoke_config is not None:
        rendered_args = render_invoke_args(invoke_config.args, effective_inputs, node.id)
        arg_suffix = "".join(f" {shlex.quote(a)}" for a in rendered_args)
        if resolved_script_path is not None or "\n" not in effective_script.strip():
            # File-reference form, or a single-line inline command: the args
            # become part of the same shell command line, immediately after
            # the command -- `sh -c "cmd args..."` hands `cmd` its own argv
            # directly, so this also covers an inline one-liner that itself
            # spawns another process (e.g. `python3 -c "..."`), which would
            # never see a `set --`-injected positional parameter unless it
            # explicitly forwarded "$@" to that child.
            effective_script = f"{effective_script}{arg_suffix}"
        else:
            # Multi-line inline shell body: there is no single command token
            # to append after, so expose the rendered args as shell
            # positional parameters ($1, $2, ..., "$@") the body reads
            # explicitly, in the SAME shell process the body itself runs in.
            effective_script = f"set --{arg_suffix}\n{effective_script}"

    outputs_config = node.outputs_config
    declares_typed_outputs = bool(node.output_schema or node.stdout_output_keys)

    # The engine's own identity vars (REQ-EXTENSION-027) ride alongside the
    # input channel rather than replacing it -- a script reads both.
    extra_env: dict[str, str] = {
        **build_reported_input_channel_env(
            node.id,
            effective_inputs,
            registry=registry,
            run_id=effective_run_id,
            node_run_id=effective_node_run_id,
            db_path=db_path,
        ),
        WORKSPACE_ROOT_ENV_VAR: str(workspace_root.resolve()),
        CONFIG_ROOT_ENV_VAR: str(config_root(workspace_root)),
        RUN_ID_ENV_VAR: effective_run_id,
        NODE_ID_ENV_VAR: node.id,
        RETRY_BUDGET_RUN_ID_ENV_VAR: retry_budget_run_id or effective_run_id,
        **(extra_environment or {}),
    }

    input_file_path = _write_input_file(effective_inputs)
    extra_env["ARTALIZED_INPUT_FILE"] = str(input_file_path)

    # A pack-addressed node's own script body may need to reach a sibling file
    # under the same pack without knowing which layer answered its own
    # ``script:``/``command:`` address -- see ``PACK_ROOT_ENV_VAR``. A
    # ``command:`` node's invocation is a bare shell command, not a
    # ``pack:relative`` address (unlike ``script:``), so ``split_pack_address``
    # never resolves one for it -- the generator's own vendored-path rewrite
    # (REQ-EXTENSION-027 AC-003) still splices a literal
    # ``"$ARTALIZED_PACK_ROOT"`` into that command text, so this falls back to
    # the pipeline's own owning pack for exactly that case rather than leaving
    # the variable unset (bug: "ARTALIZED_PACK_ROOT: parameter not set").
    pack_split = split_pack_address(script_source)
    if pack_split is not None:
        pack_name_for_root = pack_split[0]
    elif node.command is not None:
        pack_name_for_root = pipeline_pack
    else:
        pack_name_for_root = None
    # Resolved once and reused below both to populate PACK_ROOT_ENV_VAR and,
    # for a ``command:`` node, as a sandbox read-grant candidate
    # (`pack_read_grants`): a ``command:`` node's own address is bare shell
    # text, not a resolvable file path, so `resolved_script_path` alone
    # (below) never names the vendored file this command actually invokes --
    # without this, a platform-layer pack (never copied into the workspace)
    # is unreadable inside the sandbox and the vendored script fails with
    # "not found" even though it exists on the host.
    pack_root: Path | None = None
    if pack_name_for_root is not None:
        pack_root = resolve_pack_root(workspace_root, pack_name_for_root)
        if pack_root is not None:
            # REQ-PIPELINE-099: a patched helper script is found through a shadow
            # pack root that replaces the exported value (never a second variable),
            # so the wrapper's own ``$ARTALIZED_PACK_ROOT/scripts/<file>`` path
            # expression is unchanged. The installed pack stays the read-grant root.
            exported_root = overlay_pack_root() or pack_root
            extra_env = {**(extra_env or {}), PACK_ROOT_ENV_VAR: str(exported_root.resolve())}

    # AC-001: the output-file channel is always available, independent of
    # ``outputs_config``/``outputs:`` -- both the REQ-PIPELINE-020 routing
    # mode and REQ-PIPELINE-032/034 typed-output capture reuse this same file.
    output_file_fd, output_file_str = tempfile.mkstemp(suffix=".json", prefix="artalized_output_")
    os.close(output_file_fd)
    output_file_path = Path(output_file_str)
    extra_env["ARTALIZED_OUTPUT_FILE"] = output_file_str

    # Deliver the node's resolved additional_context to the subprocess via a
    # dedicated env var. Resolution already happened upstream (the engine applies
    # the resolved value onto the exec node before dispatch), so
    # ``node.additional_context`` is the concrete value here, not the raw
    # template. The env channel keeps stdin free for ``upstream_input`` so both
    # are independently available. When the field is absent the env map is left
    # untouched, so a plain script's execution is byte-for-byte unchanged.
    if node.additional_context:
        extra_env[ADDITIONAL_CONTEXT_ENV_VAR] = node.additional_context

    # Runtime headline channel: expose the headline file to the script and
    # tail it for the duration of the execution (persisted runs only).
    headline_stack = contextlib.ExitStack()
    try:
        headline_env = headline_stack.enter_context(
            _headline_capture(run_id, node_run_id, registry, db_path)
        )
        if headline_env:
            extra_env.update(headline_env)

        # A script body is untrusted extension code, so it runs with the baseline
        # posture: its workspace, no network, and no host environment. The only
        # additions are the engine's own channel endpoints -- the routed output
        # file here, and an interactive node's dialog directory further down --
        # and whatever the node's own capability declaration is granted below.
        channel_paths: tuple[Path, ...] = (
            (output_file_path,) if output_file_path is not None else ()
        ) + _headline_channel_paths(headline_env)

        # A declared capability is a request the platform answers, so the grant is
        # the intersection of what the node asked for with what operator policy
        # permits -- never the declaration alone. A node that declared nothing
        # yields an empty conveyance here and the arguments below collapse back to
        # the baseline call, so its confinement is byte-for-byte what it was.
        conveyed = convey_script_capabilities(
            node,
            db_path=db_path,
            pipeline_pack=pipeline_pack,
            host_credentials=_host_credential_resolvers(
                node.capabilities,
                db_path=db_path,
                pipeline_id=pipeline_id,
                run_id=run_id,
                workspace_root=workspace_root,
            ),
            workspace_root=workspace_root,
            repository_access=repository_access,
        )
        _report_withheld_capabilities(
            node.id,
            conveyed,
            registry=registry,
            run_id=effective_run_id,
            node_run_id=effective_node_run_id,
        )
        if conveyed.credentials:
            extra_env = {**(extra_env or {}), **conveyed.credentials}

        # REQ-SECURITY-011: git signing is a per-pack grant applied to script and
        # agent nodes. Its scratch directory holds the refusal shim or the GPG
        # home and is released with the node's other resources. It never
        # touches the network posture.
        def report_signing_warning(warning: str) -> None:
            if registry is not None and effective_run_id and effective_node_run_id:
                _emit_and_persist(
                    warning + "\n",
                    registry,
                    None,
                    effective_run_id,
                    effective_node_run_id,
                    stream="stderr",
                )
            print(warning, file=sys.stderr)

        signing = _apply_git_signing(
            node_type=node.type,
            resources=headline_stack,
            env=extra_env,
            executables=conveyed.executables,
            db_path=db_path,
            pipeline_id=pipeline_id,
            run_id=run_id,
            scratch_run_id=effective_run_id,
            workspace_root=workspace_root,
            exec_cwd=exec_cwd,
            report_warning=report_signing_warning,
        )
        # REQ-SECURITY-012: the workspace origin is reached through the engine's
        # git broker, never through SSH inside the sandbox. Without the sandbox the
        # node runs with the host's own git and credentials, so there is nothing to
        # keep out and nothing exposes the broker's helper: rewriting the origin to
        # it would only break every `git fetch origin` with "'remote-artalized' is
        # not a git command".
        if _sandbox_enforced(workspace_root):
            origin_access = _apply_git_origin_access(
                node=node,
                conveyed=conveyed,
                resources=headline_stack,
                env=signing.env,
                executables=signing.executables,
                db_path=db_path,
                run_id=run_id,
                scratch_run_id=effective_run_id,
                exec_cwd=exec_cwd,
            )
            if conveyed.run_exercises:
                origin_access = _apply_exercise_broker(
                    origin_access,
                    node=node,
                    script_path=resolved_script_path,
                    resources=headline_stack,
                    environment=_exercise_run_environment(
                        db_path, pipeline_id, run_id, workspace_root
                    ),
                    scratch_run_id=effective_run_id,
                    workspace_root=workspace_root,
                )
        else:
            origin_access = GitOriginAccessAdditions(
                env=dict(signing.env),
                executables=dict(signing.executables),
                writable_paths=(),
                socket_binds={},
            )
        tool_folder_warnings: list[str] = []
        report_step_warning = _step_warning_reporter(registry, run_id, node_run_id, db_path)

        def report_tool_folder_warning(warning: str) -> None:
            tool_folder_warnings.append(warning)
            report_step_warning(warning)

        policy = _extension_policy(
            workspace_root=workspace_root,
            exec_cwd=exec_cwd,
            run_id=effective_run_id,
            injected_env=origin_access.env,
            writable_paths=channel_paths + signing.writable_paths + origin_access.writable_paths,
            readable_paths=pack_read_grants(workspace_root, resolved_script_path, pack_root)
            + overlay_read_grants()
            + platform_paths
            + (input_file_path,),
            executables=origin_access.executables or None,
            socket_binds={**signing.socket_binds, **origin_access.socket_binds} or None,
            file_binds=signing.file_binds or None,
            network=conveyed.network,
            wall_clock_seconds=wall_clock_seconds,
            repository_grants=conveyed.repositories,
            owner_links=conveyed.owner_links,
            report_warning=report_tool_folder_warning,
        )
        prepare_owner_link_reach(policy, conveyed.owner_links, workspace_root, exec_cwd)
        if run_id is None:
            # No real run owns the synthesized id, so no run driver will clean
            # its home: it is this one execution's scratch home.
            headline_stack.callback(cleanup_run_home_dirs, effective_run_id)

        _capture_script_snapshot(db_path, node_run_id, node, rendered_args, effective_inputs)
        try:
            if node.interactive and db_path is not None:
                returncode, stdout, stderr = asyncio.run(
                    _run_interactive_script(
                        effective_script,
                        policy,
                        effective_run_id,
                        effective_node_run_id,
                        node.id,
                        registry,
                        upstream_input=upstream_input,
                        db_path=db_path,
                        workspace_root=workspace_root,
                    )
                )
            else:
                returncode, stdout, stderr = asyncio.run(
                    _stream_script(
                        effective_script,
                        policy,
                        effective_run_id,
                        effective_node_run_id,
                        registry,
                        workspace_root,
                        upstream_input=upstream_input,
                        db_path=db_path,
                    )
                )
        except SandboxUnsupportedExecutableError as unsupported:
            # A declared generated-pack executable that cannot run confined fails the node
            # with the sandbox's own reason; any other node keeps the exception it raised.
            if not _declared_generated_executables(node):
                raise
            raise NodeExecutionError(f"Script node '{node.id}': {unsupported}") from unsupported

        if stream_capture is not None:
            stream_capture.update(stdout=stdout, stderr=stderr, returncode=str(returncode))

        if outputs_config is not None:
            # The node's output is the matched channel key, which loses the
            # script's real stdout/stderr. Stash the raw text so the engine can
            # persist it in the node_run output_detail (REQ-PIPELINE-057 bug-001).
            if output_sink is not None:
                output_sink["stdout"] = stdout
                output_sink["stderr"] = stderr
                if declares_typed_outputs:
                    # REQ-PIPELINE-126 AC-002: the node's output is the routed
                    # channel, so its typed values travel beside it for the
                    # engine to validate and store.
                    output_sink[TYPED_OUTPUT_SINK_KEY] = _finalize_script_output_text(
                        node, output_file_path, stdout
                    )
            return _resolve_script_output_channel(
                outputs_config, node.id, returncode, stdout, output_file_path
            )

        combined = stdout + stderr
        if returncode != 0:
            # Stash the captured stdout/stderr before raising so the engine's
            # node-failure handler can persist it on the node_run (bug-013) —
            # without this the diagnostic output the script wrote before
            # dying is lost, leaving the monitor pane with nothing to render.
            if output_sink is not None:
                output_sink["stdout"] = stdout
                output_sink["stderr"] = stderr
            # A ceiling breach is reported as such rather than as a generic
            # non-zero exit, so the operator sees which limit stopped the node.
            _check_extension_failure_cause(node.id, returncode, combined, stderr)
            notes: list[str] = []
            if returncode == _COMMAND_NOT_FOUND_EXIT_CODE and _sandbox_enforced(workspace_root):
                hint = missing_tool_hint(policy, stderr, db_path)
                if hint is not None:
                    notes.append(hint)
            # A folder that was left out can be why the step failed.
            notes.extend(tool_folder_warnings)
            # The stored failure reason is cut at its end, so the notes come before the output.
            explanation = (
                "\n".join([*notes, "Output of the step:", combined]) if notes else combined
            )
            message = f"Script node '{node.id}' exited with code {returncode}: {explanation}"
            if conveyed.withheld:
                # A withheld capability grant is otherwise only a stderr warning
                # logged before dispatch (see above); folding it into the raised
                # error is what makes a resulting failure (e.g. a bare-name
                # executable the node relied on never landing on PATH)
                # traceable back to "declared capability not conveyed" instead
                # of reading as an unexplained missing-file error (bug-022).
                message += f" (declared capabilities not conveyed: {', '.join(conveyed.withheld)})"
            raise ScriptNodeExitError(message, returncode)

        if declares_typed_outputs:
            # REQ-PIPELINE-034 AC-004/AC-005: the engine validates this text
            # against the node's declared schema (empty/invalid payloads
            # surface as the usual structured validation error there).
            if output_sink is not None:
                output_sink["stdout"] = stdout
                output_sink["stderr"] = stderr
            return _finalize_script_output_text(node, output_file_path, stdout)
        return combined
    finally:
        headline_stack.close()
        try:
            output_file_path.unlink(missing_ok=True)
        except OSError:
            pass
        try:
            input_file_path.unlink(missing_ok=True)
        except OSError:
            pass


def _coerce_choice(response: str | None) -> str:
    """Reduce an accumulated dialog response to its candidate choice token.

    The server builds a dialog response by joining the human's turn messages,
    which may carry surrounding whitespace or, on a multi-turn exchange, prior
    lines. Compare/return the trimmed last non-empty line so a plain ``yes``
    answer matches a declared choice (bug-012). Empty input yields ``""``.
    """
    if not response:
        return ""
    for line in reversed(response.splitlines()):
        stripped = line.strip()
        if stripped:
            return stripped
    return ""


def _resolve_registered_pipeline_id(
    db_path: Path,
    workspace_root: Path,
    fallback_pipeline_id: str,
    run_id: str | None = None,
) -> str:
    """Resolve the `pipelines.id` row `hitl_items.pipeline_id` must satisfy (FK).

    `hitl_items.pipeline_id` is a foreign key into `pipelines.id`, but the
    engine's own `pipeline_id` local -- the pipeline *definition's* id, e.g.
    `pack/pipeline-name` -- is not always the same string as the row the
    server registered for this run. It diverges for a nested/sub-pipeline
    invocation (a review node inside a pipeline another pipeline invokes),
    where the definition id names the sub-pipeline but only the top-level
    invocation's row exists in `pipelines`. Inserting the definition id
    there raises `sqlite3.IntegrityError: FOREIGN KEY constraint failed` --
    exactly the failure this function exists to avoid, matching the lookup
    `_run_dialog_pause_cycle` already performs for the same reason.

    A workspace routinely has more than one row registered against it (the
    demo alone registers dozens), so picking "any row for this workspace"
    (bug-010) attributes the item to an arbitrary sibling pipeline. Instead:

    1. Try an exact match on `fallback_pipeline_id` itself -- the common,
       unambiguous case of a top-level run whose definition id already is
       its own registered row.
    2. If that misses and `run_id` is given, walk the run's `parent_run_id`
       chain to the top-level run (the nested-invocation case this function
       exists for) and match its `pipeline_id` exactly instead.

    Falls back to `fallback_pipeline_id` unchanged when neither resolves --
    e.g. a native/detached run never routed through the server.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        workspace_str = str(workspace_root.resolve())
        try:
            row = conn.execute(
                "SELECT id FROM pipelines WHERE workspace_path = ? AND id = ? LIMIT 1",
                (workspace_str, fallback_pipeline_id),
            ).fetchone()
        except sqlite3.OperationalError:
            # A standalone engine state database (an exercise run) registers no pipelines.
            return fallback_pipeline_id
        if row:
            return row[0]

        if run_id is not None:
            top_pipeline_id: str | None = None
            current_run_id: str | None = run_id
            while current_run_id is not None:
                run_row = conn.execute(
                    "SELECT pipeline_id, parent_run_id FROM runs WHERE id = ?",
                    (current_run_id,),
                ).fetchone()
                if run_row is None:
                    break
                top_pipeline_id, current_run_id = run_row
            if top_pipeline_id is not None:
                row = conn.execute(
                    "SELECT id FROM pipelines WHERE workspace_path = ? AND id = ? LIMIT 1",
                    (workspace_str, top_pipeline_id),
                ).fetchone()
                if row:
                    return row[0]
    finally:
        conn.close()
    return fallback_pipeline_id


def _move_live_node_run_status(
    conn: sqlite3.Connection, node_run_id: str, status: NodeRunStatus
) -> None:
    """Set a node run's status unless it already reached a terminal state.

    The dialogue pause cycle moves a node run between ``running`` and ``hitl_needed``
    with a plain write. A concurrent writer (cancelling the node run's fan-out branch)
    may have ended it meanwhile, and that terminal state must not be overwritten.
    """
    placeholders = ",".join("?" for _ in _TERMINAL_NODE_RUN_STATUSES)
    conn.execute(
        f"UPDATE node_runs SET status = ? WHERE id = ? AND status NOT IN ({placeholders})",
        (status.value, node_run_id, *_TERMINAL_NODE_RUN_STATUSES),
    )


def _insert_dialog_item(
    conn: sqlite3.Connection,
    item_id: str,
    pipeline_id: str,
    content: str,
    now: str,
    run_id: str,
    node_run_id: str,
    label: str,
    content_blocks_json: str | None = None,
    reprompt: bool = False,
    recommended: str | None = None,
    recommended_reason: str | None = None,
) -> None:
    """Insert a new hitl_items row for a dialog-channel pause with an atomically-assigned turn_index.

    Uses BEGIN IMMEDIATE so the COUNT(*) read and INSERT are serialised —
    concurrent calls for the same (run_id, node_run_id) cannot both observe
    the same count and produce duplicate turn_index values.

    `content_blocks_json` (REQ-SERVER-009) is the already-JSON-encoded
    `content_blocks` list from `request.json`, or `None` for a plain
    text/choice prompt -- preserving the v1 text-only row shape.

    `reprompt` is True for a turn the engine re-asked after refusing a choice
    answer, so a client reads the structured flag instead of matching prompt text.

    `recommended` / `recommended_reason` (REQ-CLI-037) are the already-checked
    recommended answer and its reason, written on every turn including re-prompts.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        turn_index: int = conn.execute(
            "SELECT COUNT(*) FROM hitl_items WHERE run_id = ? AND node_run_id = ?",
            (run_id, node_run_id),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO hitl_items "
            "(id, pipeline_id, content, status, response, created_at, updated_at,"
            " run_id, node_run_id, node_label, turn_index, content_blocks, reprompt,"
            " recommended, recommended_reason) "
            "VALUES (?, ?, ?, 'pending', NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                item_id,
                pipeline_id,
                content,
                now,
                now,
                run_id,
                node_run_id,
                label,
                turn_index,
                content_blocks_json,
                1 if reprompt else 0,
                recommended,
                recommended_reason,
            ),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise


# Content-block ``type`` marker (REQ-SERVER-009's structured-content
# extension) that tags a ``hitl_items`` row as a review-node decision rather
# than a plain dialogue turn. Reused as the single discriminator on both the
# write side (`create_review_hitl_item`) and the read side (server
# `_is_review_item`), so the two never drift.
REVIEW_CONTENT_BLOCK_TYPE = "review"


def create_review_hitl_item(
    db_path: Path,
    pipeline_id: str,
    run_id: str,
    node_run_id: str,
    node_label: str,
    producer_node_id: str,
    in_band_output: str | None,
    out_of_band_paths: list[str],
    workspace_root: Path | None = None,
    output_schema: dict[str, dict[str, object]] | None = None,
    in_band: bool = True,
    decision_form: dict[str, object] | None = None,
) -> str:
    """Insert a pending review-decision ``hitl_items`` row (REQ-PIPELINE-051 AC-003).

    Reuses the existing ``hitl_items`` lifecycle and the atomically-assigned
    ``turn_index`` insertion helper (`_insert_dialog_item`) unchanged. The
    row is tagged as a review item via a ``content_blocks`` entry of
    ``type: "review"`` (REQ-SERVER-009's structured-content extension)
    instead of a new column, so every existing reader of ``hitl_items``
    (the poller, ``hitl.get_chunk``, the history endpoint) carries a review
    payload through with no schema change.

    ``pipeline_id`` is the caller's local pipeline-definition id (e.g.
    ``pack/pipeline-name``), which is *not* always the id the server
    registered for this run in ``pipelines`` -- `hitl_items.pipeline_id` is a
    foreign key into that table, and a review node inside a nested/
    sub-pipeline invocation has a definition id distinct from the top-level
    run's registered row, which raises `sqlite3.IntegrityError: FOREIGN KEY
    constraint failed` on insert. When ``workspace_root`` is given, the
    actually-registered id is looked up and substituted (falling back to
    ``pipeline_id`` unchanged when no row matches, e.g. a native/detached
    run never routed through the server) -- the same resolution
    `_run_dialog_pause_cycle` already performs for its own dialog items.

    ``decision_form`` is the raw ``produces.decision_form`` declaration of a
    producer that declares one (REQ-PIPELINE-129); it is added to the review
    block only when given, so a producer with no form leaves the block as before.

    Returns the new item's id, used by the caller to poll for its
    resolution via :func:`wait_for_review_decision`.
    """
    resolved_pipeline_id = (
        _resolve_registered_pipeline_id(db_path, workspace_root, pipeline_id, run_id=run_id)
        if workspace_root is not None
        else pipeline_id
    )
    item_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat()
    content = f"Review requested for the output of node '{producer_node_id}'"
    content_blocks = [
        {
            "type": REVIEW_CONTENT_BLOCK_TYPE,
            "producer_node_id": producer_node_id,
            "in_band_output": in_band_output,
            "out_of_band_paths": out_of_band_paths,
            # REQ-SERVER-041: what an edited approval is validated against.
            # `output_schema` is the producer's typed output schema in raw form
            # (None when it declares none, so an edit is a plain string);
            # `in_band` is False when the producer hands nothing downstream.
            "in_band": in_band,
            "output_schema": output_schema,
        }
    ]
    if decision_form is not None:
        content_blocks[0]["decision_form"] = decision_form
    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
    try:
        _insert_dialog_item(
            conn,
            item_id,
            resolved_pipeline_id,
            content,
            now,
            run_id,
            node_run_id,
            node_label,
            json.dumps(content_blocks),
        )
    finally:
        conn.close()
    return item_id


@dataclass(frozen=True)
class ReviewOutcome:
    """A resolved review decision as the server's ``hitl.review.decide`` recorded it.

    ``edited`` is True only for an approval that carries the reviewer's own
    ``edited_output`` (REQ-SERVER-041); ``edited_output`` is then a ``{key:
    value}`` object for a producer with a typed output schema, or a string
    replacing its in-band output otherwise.
    """

    decision: str
    feedback: str | None = None
    edited: bool = False
    edited_output: object = None
    deciding_identity: object = None


def wait_for_review_outcome(db_path: Path, item_id: str) -> ReviewOutcome:
    """Block (synchronous poll) until a review ``hitl_items`` row resolves.

    Mirrors the dialog pause cycle's poll loop (`_run_dialog_pause_cycle`)
    but is plain synchronous polling rather than ``asyncio``-based: the
    engine's ``run_pipeline`` (``engine.py``) is a plain function, not a
    coroutine, so there is no event loop to yield to here. Polls
    indefinitely -- a genuine human decision is never bounded by a deadline
    (PRD "Human-in-the-Loop by Design"), matching every other HITL wait in
    this codebase.

    The resolved ``response`` column is a JSON object written by the
    server's ``hitl.review.decide`` handler: ``{"decision": "approved" |
    "rejected", "feedback": <str | None>}``, plus, for an edited approval,
    ``"edited": true``, ``"edited_output"``, ``"original_output"`` and
    ``"deciding_identity"``. A malformed or missing response defaults to
    ``"rejected"`` with no feedback -- a decision-less item is never silently
    treated as an approval.
    """
    while True:
        # A gate-waiting branch ends when a sibling's failure cancels it (REQ-PIPELINE-138).
        # The token is read before the row: cancelling a branch also resolves its open
        # items, and that closure must never be read as the human's decision.
        raise_if_cancelled()
        conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT status, response FROM hitl_items WHERE id = ?",
                (item_id,),
            ).fetchone()
        finally:
            conn.close()

        if row and row["status"] == "resolved":
            return _parse_review_outcome(row["response"])

        cancel_aware_sleep(_HITL_STATUS_POLL_INTERVAL)


def _parse_review_outcome(response: str | None) -> ReviewOutcome:
    """Decode a resolved review item's ``response`` JSON into a :class:`ReviewOutcome`."""
    try:
        payload = json.loads(response or "{}")
    except json.JSONDecodeError:
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    decision = payload.get("decision")
    feedback = payload.get("feedback")
    if decision not in ("approved", "rejected"):
        decision = "rejected"
    edited = decision == "approved" and payload.get("edited") is True and "edited_output" in payload
    return ReviewOutcome(
        decision=decision,
        feedback=feedback if isinstance(feedback, str) else None,
        edited=edited,
        edited_output=payload.get("edited_output") if edited else None,
        deciding_identity=payload.get("deciding_identity") if edited else None,
    )


def wait_for_review_decision(db_path: Path, item_id: str) -> tuple[str, str | None]:
    """Block until a review item resolves; return ``(decision, feedback)``.

    The decision-and-feedback view of :func:`wait_for_review_outcome`, for a
    caller that has no use for an edited approval's payload.
    """
    outcome = wait_for_review_outcome(db_path, item_id)
    return outcome.decision, outcome.feedback


async def _handle_dialog_pause(
    *,
    dialog_dir: Path,
    request_data: dict,
    node_id: str,
    run_id: str,
    node_run_id: str,
    db_path: Path,
    workspace_root: Path,
    budget: "WallClockBudget | None" = None,
) -> None:
    """Handle one pause cycle: create hitl_items, transition to hitl_needed, wait, write response.

    Called by the dialog monitor when a ``request.json`` file appears in the
    dialog directory. Inserts a ``hitl_items`` row, transitions the node-run
    to ``hitl_needed``, polls indefinitely until the item is resolved, then
    writes ``response.json`` for the script to consume and transitions the
    node-run back to ``running``. There is no wall-clock deadline on this wait:
    the only way it ends without a resolution is the caller cancelling the
    enclosing task (see ``_run_interactive_script``), which raises
    ``asyncio.CancelledError`` at the next ``await`` point below. The whole
    wait is marked on ``budget`` so the script's own wall-clock ceiling is not
    consumed by time the human owns.

    Args:
        dialog_dir: Directory where request/response files are exchanged.
        request_data: Parsed JSON from ``request.json``.
        node_id: Node identifier for error messages.
        run_id: Run identifier for the hitl_items row.
        node_run_id: Node-run identifier for status transitions.
        db_path: Path to the SQLite state DB.
        workspace_root: Workspace root for pipeline_id lookup.
        budget: The running script's wall-clock budget. The pause window is
            credited back to it; ``None`` leaves the ceiling as plain elapsed
            time (a non-interactive caller has no human wait to exclude).
    """
    pause_window = budget.pause() if budget is not None else contextlib.nullcontext()
    with pause_window:
        await _run_dialog_pause_cycle(
            dialog_dir=dialog_dir,
            request_data=request_data,
            node_id=node_id,
            run_id=run_id,
            node_run_id=node_run_id,
            db_path=db_path,
            workspace_root=workspace_root,
        )


async def _run_dialog_pause_cycle(
    *,
    dialog_dir: Path,
    request_data: dict,
    node_id: str,
    run_id: str,
    node_run_id: str,
    db_path: Path,
    workspace_root: Path,
) -> None:
    """Run the pause cycle itself, re-prompting until an accepted answer lands.

    Split from :func:`_handle_dialog_pause` so the wall-clock pause window
    wraps the entire cycle -- including every re-prompt after an invalid
    choice -- rather than any single turn within it.
    """
    pipeline_id = _resolve_registered_pipeline_id(
        db_path, workspace_root, f"native-pipeline-{uuid.uuid4().hex[:8]}", run_id=run_id
    )

    prompt = request_data.get("prompt", "")
    # A `type: choice` prompt constrains the answer to `choices`. The engine
    # owns the dialog contract (the script wrote `choices` into request.json),
    # so it validates the human's answer against them here: a non-member value
    # is rejected and the human is re-prompted, never accepted and passed
    # downstream (bug-012). A non-choice prompt accepts any text as before.
    is_choice = request_data.get("type") == "choice"
    raw_choices = request_data.get("choices")
    choices: list[str] | None = (
        [str(c) for c in raw_choices]
        if is_choice and isinstance(raw_choices, list) and raw_choices
        else None
    )
    # REQ-SERVER-009: a script may additionally write a structured
    # `content_blocks` list into request.json (choice/file_ref/image blocks
    # for the WS `hitl.get_chunk` contract) alongside the legacy `prompt` /
    # `type` / `choices` fields, which continue to drive this file-protocol
    # re-prompt loop unchanged. JSON-encoded once up front since it does not
    # change across re-prompts.
    raw_content_blocks = request_data.get("content_blocks")
    content_blocks = list(raw_content_blocks) if isinstance(raw_content_blocks, list) else []
    # A client sees and validates a turn's options only through its `choice` block, so a
    # request that names its options in the legacy `choices` field alone gets one from them.
    offers_choice = any(
        isinstance(block, dict) and block.get("type") == "choice" for block in content_blocks
    )
    if choices is not None and not offers_choice:
        content_blocks.append({"type": "choice", "options": choices})
    content_blocks_json = json.dumps(content_blocks) if content_blocks else None
    recommended, recommended_reason, recommended_warning = check_recommended(
        request_data.get("recommended"),
        request_data.get("recommended_reason"),
        choices,
        content_blocks,
        node_id,
    )
    if recommended_warning:
        print(f"Warning: {recommended_warning}", file=sys.stderr)

    response: str | None = None
    accepted = False
    reprompt_suffix = ""
    while not accepted:
        # (Re-)open a pending turn. On a re-prompt after an invalid choice the
        # prompt is suffixed so the human sees why the prior answer was refused.
        content = prompt + reprompt_suffix
        item_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
        try:
            _insert_dialog_item(
                conn,
                item_id,
                pipeline_id,
                content,
                now,
                run_id,
                node_run_id,
                content,
                content_blocks_json,
                reprompt=reprompt_suffix != "",
                recommended=recommended,
                recommended_reason=recommended_reason,
            )
            _move_live_node_run_status(conn, node_run_id, NodeRunStatus.HITL_NEEDED)
            conn.commit()
        finally:
            conn.close()

        # Polls indefinitely (bug-001/arch-001) — a human response is never
        # bounded by a deadline. `asyncio.sleep` below is the task's
        # cancellation point: the caller's `monitor_task.cancel()` (see
        # `_run_interactive_script`) raises `asyncio.CancelledError` here.
        while True:
            # Read the token before the row: cancelling a branch also resolves its open items.
            raise_if_cancelled()
            conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
            conn.row_factory = sqlite3.Row
            try:
                resolved_row = conn.execute(
                    "SELECT status, response FROM hitl_items WHERE id = ?",
                    (item_id,),
                ).fetchone()
            finally:
                conn.close()

            if resolved_row and resolved_row[0] == "resolved":
                response = resolved_row[1] or ""
                break
            # A dialogue turn parked in a cancelled fan-out branch ends (REQ-PIPELINE-138).
            await asyncio.sleep(_DIALOG_ITEM_POLL_INTERVAL)

        # Validate a choice answer against the declared choices. The accumulated
        # message text may carry surrounding whitespace; compare the trimmed
        # last non-empty line so a plain "yes" answer matches.
        if choices is not None and _coerce_choice(response) not in choices:
            reprompt_suffix = f"\n\n{DIALOG_INVALID_ANSWER_MARKER} {', '.join(choices)}.)"
            continue
        accepted = True

    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
    try:
        _move_live_node_run_status(conn, node_run_id, NodeRunStatus.RUNNING)
        conn.commit()
    finally:
        conn.close()

    # For a choice answer, normalise to the matched choice so the script's
    # stdout routing sees the canonical token (e.g. "yes"), not stray whitespace.
    final_response = _coerce_choice(response) if choices is not None else response
    replace_file(dialog_dir / "response.json", json.dumps({"response": final_response}))


async def _monitor_dialog_dir(
    *,
    dialog_dir: Path,
    node_id: str,
    run_id: str,
    node_run_id: str,
    db_path: Path,
    workspace_root: Path,
    script_task: "asyncio.Task[tuple[int, str, str]]",
    budget: "WallClockBudget | None" = None,
) -> None:
    """Monitor the dialog directory for request.json files while the script runs.

    Runs concurrently with the script subprocess. Polls for ``request.json``,
    removes it after reading, handles the pause/resume cycle via
    ``_handle_dialog_pause``, then resumes polling. Exits cleanly when the
    script task completes, or when this task is itself cancelled (see
    ``_run_interactive_script``) — the caller's cancellation is the only way
    a genuine human-response wait ends without a resolution (bug-001/arch-001).

    Args:
        dialog_dir: Directory polled for ``request.json``.
        node_id: Node identifier for error messages.
        run_id: Run identifier forwarded to the hitl_items row.
        node_run_id: Node-run identifier for status transitions.
        db_path: Path to the SQLite state DB.
        workspace_root: Workspace root for pipeline_id lookup.
        script_task: The running script task; used to detect script completion.
        budget: The script's wall-clock budget, paused for each dialog turn so
            a human deliberating longer than the ceiling cannot end the node.
    """
    while not script_task.done():
        request_path = dialog_dir / "request.json"
        # The script can put a link to a file of the owner here; it is not followed.
        if request_path.exists() and not request_path.is_symlink():
            try:
                raw = request_path.read_text(encoding="utf-8")
                request_data = json.loads(raw)
                request_path.unlink(missing_ok=True)
            except (OSError, json.JSONDecodeError):
                await asyncio.sleep(_DIALOG_POLL_INTERVAL)
                continue
            await _handle_dialog_pause(
                dialog_dir=dialog_dir,
                request_data=request_data,
                node_id=node_id,
                run_id=run_id,
                node_run_id=node_run_id,
                db_path=db_path,
                workspace_root=workspace_root,
                budget=budget,
            )
        else:
            await asyncio.sleep(_DIALOG_POLL_INTERVAL)


async def _run_interactive_script(
    script: str,
    policy: SandboxPolicy,
    run_id: str,
    node_run_id: str,
    node_id: str,
    registry: "StreamRegistry | None",
    upstream_input: str | None,
    db_path: Path,
    workspace_root: Path,
) -> tuple[int, str, str]:
    """Run an interactive script with dialog-channel monitoring.

    Creates a temp directory for the dialog channel, passes it to the script
    via the ``ARTALIZED_DIALOG_DIR`` environment variable, and concurrently
    monitors for ``request.json`` files. When the script completes the monitor
    task is cancelled — the same cancellation path that ends a genuine
    human-response wait, since a human response never has a deadline. The
    script's own running time does have one, and the two coexist because the
    monitor credits every dialog pause back to the shared wall-clock budget.

    Args:
        script: Shell expression to run via ``/bin/sh -c`` inside the sandbox.
        policy: Confinement policy for the script, extended here with the
            dialog directory as an additional engine-owned channel.
        run_id: UUIDv7 run identifier for chunk tagging.
        node_run_id: UUIDv7 node-run identifier for chunk tagging and status.
        node_id: Node identifier for dialog monitoring and error messages.
        registry: Optional output stream registry.
        upstream_input: Upstream node output piped into stdin.
        db_path: Path to the SQLite state DB for hitl_items.
        workspace_root: Workspace root for pipeline_id lookup.

    Returns:
        Tuple of (returncode, stdout_text, stderr_text).
    """
    with tempfile.TemporaryDirectory() as dialog_dir_str:
        dialog_dir = Path(dialog_dir_str)
        # The dialog directory is created by the engine and handed to the
        # script as its request/response channel, so it is granted explicitly
        # rather than reachable as ambient filesystem access.
        dialog_policy = policy.with_writable_paths([dialog_dir]).with_env(
            {"ARTALIZED_DIALOG_DIR": dialog_dir_str}
        )

        # One budget shared by the script's wall-clock guard and the dialog
        # monitor: the guard spends it, the monitor credits back every window
        # the node is parked on a human.
        budget = WallClockBudget(dialog_policy.limits.wall_clock_seconds)

        script_task: asyncio.Task[tuple[int, str, str]] = asyncio.create_task(
            _stream_script(
                script,
                dialog_policy,
                run_id,
                node_run_id,
                registry,
                workspace_root,
                upstream_input=upstream_input,
                budget=budget,
                db_path=db_path,
            )
        )
        monitor_task = asyncio.create_task(
            _monitor_dialog_dir(
                dialog_dir=dialog_dir,
                node_id=node_id,
                run_id=run_id,
                node_run_id=node_run_id,
                db_path=db_path,
                workspace_root=workspace_root,
                script_task=script_task,
                budget=budget,
            )
        )
        try:
            await asyncio.wait({script_task, monitor_task}, return_when=asyncio.FIRST_COMPLETED)
            if not script_task.done() and monitor_task.exception() is not None:
                # The monitor is the script's only way to reach a human: once
                # it has failed, the script would wait for an answer that can
                # never arrive, so the node fails with the monitor's error
                # instead of hanging.
                script_task.cancel()
                raise NodeExecutionError(
                    f"Node '{node_id}': the dialog monitor failed, so no answer can reach "
                    f"the script: {monitor_task.exception()}"
                ) from monitor_task.exception()
            returncode, stdout, stderr = await script_task
        finally:
            monitor_task.cancel()
            try:
                await monitor_task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
            if not script_task.done():
                script_task.cancel()
                try:
                    await script_task
                except (asyncio.CancelledError, Exception):
                    pass

        return returncode, stdout, stderr


def _mock_named_input_lines(node: PipelineNode, named_inputs: dict[str, str] | None) -> list[str]:
    """Return one ``name: value`` line per named input an agent node was wired to.

    ``upstream_output`` is already the mock's primary input text and is skipped;
    an empty value keeps its ``name:`` line so a scenario can route on an input
    that was left empty.
    """
    lines: list[str] = []
    if node.type == NodeType.AGENT and named_inputs:
        lines = [
            f"{name}: {value}" for name, value in named_inputs.items() if name != "upstream_output"
        ]
    return ["\n".join(lines)] if lines else []


def _execute_mock_agent(
    *,
    node: PipelineNode,
    pipeline_id: str,
    workspace_root: Path,
    upstream_input: str | None,
    node_run_id: str | None,
    db_path: "Path | None" = None,
    streaming: bool = False,
    run_id: str | None = None,
    registry: StreamRegistry | None = None,
    variable_scope: str | None = None,
    mcp_node_id: str | None = None,
    invocation_kind: str = "agent_node",
    named_inputs: dict[str, str] | None = None,
) -> tuple[str, str | None]:
    """Execute the artalized-mock-agent for a workflow or agent_router node.

    Writes upstream input to a temp file, builds the MCP config, invokes
    the mock agent CLI, and returns (stdout, None).

    When ``streaming`` is set (the active binding is streaming-capable), the
    mock agent's output is split into deterministic incremental chunks that are
    emitted to ``registry`` and persisted via ``append_output_chunk`` so
    CI/demo exercises the incremental-chunk path without a real LLM
    (REQ-PIPELINE-058). The returned final output is unchanged (AC-006).

    Args:
        node: Pipeline node to execute.
        pipeline_id: Running pipeline identifier.
        workspace_root: Workspace root (sets subprocess CWD).
        upstream_input: Resolved upstream output written to the input file.
        node_run_id: Active node-run identifier for MCP config.
        streaming: When True, split the result into persisted incremental chunks.
        run_id: Run identifier for chunk tagging (required when streaming).
        registry: Optional live-output registry for the websocket path.
        variable_scope: ``run_variables`` scope key for the node's MCP tools;
            defaults to the effective run id.
        mcp_node_id: Identity override for the MCP spawn's ``ARTALIZED_NODE_ID``
            (REQ-PIPELINE-062 AC-002/AC-003). ``None`` uses the node's own
            storage key; a fan-out interior branch invocation passes its
            branch-qualified key instead.
        invocation_kind: `node_run_usage` ledger classification for this
            invocation (REQ-PIPELINE-082 AC-001), forwarded to
            :func:`_record_node_run_usage` exactly like the real ai_tool
            paths in :func:`execute_agent_node`/:func:`execute_agent_router_node` --
            the mock agent is a first-party AI-tool invocation like any
            other and must append its own ledger row (bug-001) even though
            it never reports token usage (``usage_reported`` is always
            ``False`` here).

    Returns:
        Tuple of (stdout output, None). Session ID is always None for mock.

    Raises:
        NodeExecutionError: If the mock agent exits with a non-zero exit code.
    """
    effective_run_id = run_id if run_id is not None else pipeline_id
    mcp_node_id = mcp_node_id if mcp_node_id is not None else storage_key(node)
    mcp_config = build_mcp_config(
        effective_run_id,
        mcp_node_id,
        db_path,
        interactive=node.interactive,
        variable_scope=variable_scope,
        workspace_root=workspace_root,
    )

    with (
        contextlib.ExitStack() as home_cleanup,
        _node_tmp_dir(effective_run_id, mcp_node_id) as tmp_path,
        host_engine_tools(mcp_config, workspace_root) as engine_tools,
    ):
        if run_id is None:
            home_cleanup.callback(cleanup_run_home_dirs, effective_run_id)
        mcp_path = write_mcp_config_file(mcp_config, tmp_path, engine_tools.socket_path)

        input_path = tmp_path / "input.txt"
        # An agent_router node's resolved `additional_context` IS its routing question --
        # it is the whole of what the real agent decides from (`build_agent_router_prompt`).
        # Without it the scripted mock sees only the upstream blob and cannot
        # emulate any decision that turns on something else, such as a launch
        # input the question interpolates; a mock that always takes the same
        # branch is not a scripted routing decision at all. Appended rather than
        # substituted so a scenario branching on the upstream content keeps
        # matching exactly as before.
        #
        # REQ-PIPELINE-082: an ``agent`` node's `additional_context` is
        # appended for the same reason on its AC-008 output-schema retry
        # attempts. `_execute_node_with_output_retry` rewrites
        # `additional_context` to append its "Your previous output failed
        # schema validation: ..." error text before re-invoking the SAME
        # node -- the real ai_tool path threads that into the resumed
        # session's prompt (`_build_llm_command`), and without also
        # surfacing it here a scripted mock scenario has no visible signal
        # that distinguishes a retry attempt from the first one, so it could
        # never script "fail once, then succeed on the corrective retry".
        # Every pre-existing agent scenario keeps matching unchanged: this
        # only appends text, and only when the node's own additional_context
        # is set (unset for a node not currently retrying).
        input_sections = [upstream_input or ""]
        if node.type in (NodeType.AGENT_ROUTER, NodeType.AGENT) and node.additional_context:
            input_sections.append(node.additional_context)
        # REQ-PLATFORM-060: an agent's named inputs (the launch inputs it is wired
        # to, say) reach the real agent through `read_input`; the scripted mock
        # sees them as `name: value` lines so a scenario can route on them. Only
        # a scenario that matches on such text is affected.
        input_sections.extend(_mock_named_input_lines(node, named_inputs))
        input_path.write_text(
            "\n\n".join(section for section in input_sections if section), encoding="utf-8"
        )

        output_path = tmp_path / "output.txt"

        if db_path is not None and node_run_id is not None:
            capture_parts(
                db_path,
                node_run_id,
                {
                    "rendered_prompt": "\n\n".join(
                        [node.prompt or f"skill: {node.skill}", input_path.read_text("utf-8")]
                    )
                },
            )

        cmd = [_resolve_mock_agent_exe()]
        mock_workflow: Path | None = None
        if node.skill:
            cmd += ["--skill", node.skill]
            # The engine owns mock-workflow resolution because only it knows the
            # layered pack lookup: a workspace copy, or the platform source of a
            # first-party pack. The agent's own working-directory lookup would
            # miss the latter, and the sandbox would not expose it either.
            mock_workflow = _resolve_mock_workflow(workspace_root, node.skill, node.pack)
            if mock_workflow is not None:
                cmd += ["--workflow-file", str(mock_workflow)]
        if node.prompt:
            cmd += ["--prompt", node.prompt]
        cmd += [
            "--input",
            str(input_path),
            "--output",
            str(output_path),
            "--mcp-config",
            str(mcp_path),
        ]

        # The mock agent is a first-party binary, but AC-005 admits no
        # first-party exemption: it traverses the same boundary a marketplace
        # pack would, with the same deny-by-default posture. It needs no
        # network; its input/output/MCP files live in the node tmp directory,
        # which the engine grants as an explicit channel.
        mock_policy = _extension_policy(
            workspace_root=workspace_root,
            exec_cwd=workspace_root,
            run_id=effective_run_id,
            writable_paths=(tmp_path,),
            socket_binds={engine_tools.socket_path: engine_tools.socket_path},
            readable_paths=(
                *_ai_tool_runtime_paths(_MOCK_AGENT_AI_TOOL),
                *pack_read_grants(workspace_root, mock_workflow),
            ),
            report_warning=_step_warning_reporter(registry, run_id, node_run_id, db_path),
        )

        if streaming and run_id is not None and node_run_id is not None:
            # Deterministic mock streaming mirrors the real stream-json path:
            # each reasoning/tool-call line is emitted and persisted the moment
            # the mock agent flushes it, preserving the mock's per-line cadence
            # so the run monitor fills in incrementally WHILE the node runs
            # rather than receiving a single burst after completion. ONLY the
            # trailing structured line (the final payload) is returned as the
            # node's result, keeping the final output identical to a
            # non-streaming run so the engine's typed-output validation sees the
            # JSON payload, not the leading reasoning text. Persistence is
            # DB-mediated and never gated on a UI.
            chunk_sink: _ChunkSink | None = None
            if db_path is not None:
                chunk_sink = _ChunkSink(IdentityStore(db_path), run_id, node_run_id)
            with _usage_recorded_when_the_call_is_ended(
                db_path, run_id, node.id, node_run_id, invocation_kind=invocation_kind
            ):
                returncode, chunks, stderr_text = asyncio.run(
                    _stream_mock_agent(
                        cmd,
                        policy=mock_policy,
                        run_id=run_id,
                        node_run_id=node_run_id,
                        registry=registry,
                        chunk_sink=chunk_sink,
                        workspace_root=workspace_root,
                        db_path=db_path,
                    )
                )
            if returncode != 0:
                mock_output = "\n".join(chunks) + stderr_text
                _record_node_run_usage(
                    db_path,
                    run_id,
                    node.id,
                    node_run_id,
                    None,
                    invocation_kind=invocation_kind,
                    outcome_status="error",
                    partial_cause=end_cause_of_exit_without_result(
                        returncode, mock_output, stderr_text
                    ),
                )
                _raise_mock_agent_error(node, returncode, mock_output)
            _record_node_run_usage(
                db_path,
                run_id,
                node.id,
                node_run_id,
                None,
                invocation_kind=invocation_kind,
                outcome_status="success",
            )
            if node.output_delivery == OutputDelivery.FINAL_MESSAGE:
                # REQ-PIPELINE-116: the structured block spans several lines, so
                # a final-message node's output is the whole stream, as it is in
                # the non-streaming path below.
                return "\n".join(chunks), None
            final_output = chunks[-1] if chunks else ""
            return final_output, None

        with _usage_recorded_when_the_call_is_ended(
            db_path, run_id, node.id, node_run_id, invocation_kind=invocation_kind
        ):
            result = run_extension(
                cmd,
                mock_policy,
                enforced=_sandbox_enforced(workspace_root),
                human_wait_probe=_human_wait_probe(db_path, node_run_id),
            )
        if result.returncode != 0:
            _record_node_run_usage(
                db_path,
                run_id,
                node.id,
                node_run_id,
                None,
                invocation_kind=invocation_kind,
                outcome_status="error",
                partial_cause=end_cause_of_exit_without_result(
                    result.returncode,
                    (result.stdout or "") + (result.stderr or ""),
                    result.stderr or "",
                ),
            )
            _raise_mock_agent_error(
                node, result.returncode, (result.stdout or "") + (result.stderr or "")
            )
        _record_node_run_usage(
            db_path,
            run_id,
            node.id,
            node_run_id,
            None,
            invocation_kind=invocation_kind,
            outcome_status="success",
        )
        return result.stdout or "", None


def _raise_mock_agent_error(node: PipelineNode, returncode: int, output: str) -> None:
    """Raise a uniform :class:`NodeExecutionError` for a failed mock agent run."""
    _check_extension_failure_cause(node.id, returncode, output)
    node_ref = _instruction_reference(node)
    raise NodeExecutionError(
        f"Mock agent node '{node.id}' ({node_ref}) exited with code {returncode}: {output}"
    )


async def _stream_mock_agent(
    cmd: list[str],
    *,
    policy: SandboxPolicy,
    run_id: str,
    node_run_id: str,
    registry: StreamRegistry | None,
    chunk_sink: "_ChunkSink | None",
    workspace_root: Path,
    db_path: "Path | None" = None,
) -> tuple[int, list[str], str]:
    """Run the mock agent, streaming each stdout line as it is produced.

    Mirrors the real stream-json path (:func:`_stream_agent_json`): the mock
    agent flushes one reasoning/tool-call line at a time on its own cadence, and
    each non-empty line is emitted to ``registry`` and persisted through
    ``chunk_sink`` at the moment it arrives — never buffered and burst after the
    subprocess exits. One chunk per non-empty line preserves ordering; the
    trailing line is the structured result the caller returns verbatim.

    Args:
        workspace_root: Root of the target workspace, forwarded to
            :func:`_sandbox_enforced` (REQ-SECURITY-006).

    Returns:
        Tuple of (returncode, ordered non-empty chunk lines, stderr text).

    Raises:
        SandboxLimitExceeded: If the mock agent exceeds its wall-clock limit.
    """
    proc = await spawn_extension(
        cmd,
        policy,
        enforced=_sandbox_enforced(workspace_root),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    if proc.pid is not None:
        _record_node_run_pid(db_path, node_run_id, proc.pid)

    chunks: list[str] = []
    stderr_chunks: list[str] = []

    async def _read_stdout() -> None:
        while True:
            line = await proc.stdout.readline()
            if not line:
                break
            content = line.decode(errors="replace").rstrip("\r\n")
            if not content.strip():
                continue
            _emit_and_persist(content, registry, chunk_sink, run_id, node_run_id)
            chunks.append(content)

    async def _read_stderr() -> None:
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            stderr_chunks.append(line.decode(errors="replace"))

    async def _drain() -> None:
        await asyncio.gather(_read_stdout(), _read_stderr())
        await proc.wait()

    await _guard_wall_clock_excluding_human_waits(
        _drain(), proc, policy.limits, db_path=db_path, node_run_id=node_run_id
    )
    return exit_code_of(proc), chunks, "".join(stderr_chunks)


def _close_abandoned_dialogue(db_path: Path, node_run_id: str) -> bool:
    """Close the questions an exited agent left open; report whether it was waiting on one.

    Only the agent's own ``human_input`` call can receive an answer, so a
    question still open once the process is gone can never be answered. A node
    run still parked in ``hitl_needed`` goes back to ``running``, from where it
    can record an outcome.
    """
    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
    try:
        row = conn.execute("SELECT status FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        was_waiting = row is not None and row[0] == NodeRunStatus.HITL_NEEDED.value
        conn.execute(
            "UPDATE hitl_items SET status = 'resolved', updated_at = ? "
            "WHERE node_run_id = ? AND status != 'resolved'",
            (datetime.now(timezone.utc).isoformat(), node_run_id),
        )
        if was_waiting:
            _move_live_node_run_status(conn, node_run_id, NodeRunStatus.RUNNING)
        conn.commit()
    finally:
        conn.close()
    return was_waiting


def _raise_on_agent_failure(
    node: PipelineNode,
    returncode: int,
    stdout: str,
    stderr: str,
    db_path: "Path | None",
    node_run_id: "str | None",
    run_id: "str | None" = None,
    output_scope: "str | None" = None,
) -> None:
    """Fail an agent node whose AI tool exited non-zero or did not complete its dialogue.

    Shared by every subprocess backend so the failure contract stays in one
    place. ``run_id`` and ``output_scope`` locate the node's written outputs so
    a node that declared its interaction unnecessary
    (``INTERACTION_NOT_NEEDED``) is told apart from one that skipped it.
    """
    # Before any outcome is recorded: a node run left in ``hitl_needed`` accepts none.
    abandoned_question = (
        node.interactive
        and db_path is not None
        and node_run_id is not None
        and _close_abandoned_dialogue(db_path, node_run_id)
    )

    if returncode != 0:
        _check_extension_failure_cause(node.id, returncode, stdout + stderr, stderr)
        node_ref = _instruction_reference(node)
        raise NodeExecutionError(
            f"Agent node '{node.id}' ({node_ref}) exited with code {returncode}: {stdout + stderr}"
        )

    if abandoned_question:
        raise NodeExecutionError(
            f"Interactive agent node '{node.id}' exited while its question to a human "
            f"was still unanswered, so nothing was decided. Agent output: {stdout + stderr}"
        )

    # bug-009: an interactive node's declared purpose is a human dialogue.
    # When the subprocess exits cleanly but not a single human_input
    # interaction was opened during the run (e.g. the tool call was denied
    # or the agent never called it), reporting success would leave the
    # operator a one-way transcript and a green check for a dialogue that
    # never happened — fail the node with an explanation instead. A node that
    # wrote INTERACTION_NOT_NEEDED=true declared there was nothing to decide
    # (REQ-EXTENSION-081); only a silent skip fails.
    if (
        node.interactive
        and db_path is not None
        and node_run_id is not None
        and _count_human_input_interactions(db_path, node_run_id) == 0
        and not (
            run_id is not None
            and output_scope is not None
            and _interaction_declared_not_needed(db_path, run_id, output_scope)
        )
    ):
        raise NodeExecutionError(
            f"Interactive agent node '{node.id}' exited without opening a "
            f"human dialogue: the agent never called the engine's "
            f"human_input tool, so the operator interaction this node "
            f"declares never started. Agent output: {stdout + stderr}"
        )


def _instruction_reference(node: PipelineNode) -> str:
    """Name the source of an agent node's instructions for a failure message."""
    if node.prompt_file:
        return f"prompt_file: {node.prompt_file!r}"
    return f"prompt: {node.prompt!r}" if node.prompt else f"skill: {node.skill}"


def _with_prompt_file_contents(node: PipelineNode, workspace_root: Path) -> PipelineNode:
    """Return *node* with its ``prompt_file`` contents as the prompt, or *node* unchanged.

    The address resolves through the pack's layers like a ``script:`` address
    (:func:`resolve_prompt_file`), and a patched copy in force replaces the
    file as it replaces a script. The file is read in the engine process and
    handed to the backend as prompt text, never executed, so it needs no
    sandbox grant. Its contents are used verbatim. Startup already refused an
    address that resolved to no readable text; this read fails the node when
    the file has since gone missing, become unreadable or been emptied.
    """
    if not node.prompt_file:
        return node
    prompt_path = overlay_own_file_path() or resolve_prompt_file(workspace_root, node.prompt_file)
    if prompt_path is None:
        raise NodeExecutionError(
            f"Agent node '{node.id}': cannot read prompt_file '{node.prompt_file}': no "
            f"file at that address inside the workspace or the addressed pack"
        )
    try:
        prompt_text = prompt_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise NodeExecutionError(
            f"Agent node '{node.id}': cannot read prompt_file '{node.prompt_file}': {exc}"
        ) from exc
    if not prompt_text.strip():
        raise NodeExecutionError(
            f"Agent node '{node.id}': prompt_file '{node.prompt_file}' is empty; it must hold "
            f"the node's instruction text"
        )
    return replace(node, prompt=prompt_text)


def execute_agent_node(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    workspace_root: Path,
    model_mapping: dict[str, str],
    pipeline_id: str,
    predecessor_session_id: str | None = None,
    upstream_input: str | None = None,
    node_run_id: str | None = None,
    run_id: str | None = None,
    registry: StreamRegistry | None = None,
    db_path: "Path | None" = None,
    exec_root: "Path | None" = None,
    variable_scope: str | None = None,
    mcp_node_id: str | None = None,
    interpolated_inputs: dict[str, str] | None = None,
    invocation_kind: str = "agent_node",
    engine_default_cache_ttl: CacheTtl | None = None,
    named_inputs: dict[str, str] | None = None,
    single_shot_route: SingleShotRoute | None = None,
) -> tuple[str, str | None]:
    """Execute an ``agent`` node by invoking the AI tool CLI.

    The Artalized MCP server is auto-wired as a stdio subprocess for the
    duration of the invocation.

    ``workspace_root`` is the definition root (skills, node bundles, MCP
    context resolve from the owning registered workspace). ``exec_root``, when
    supplied, is the caller's invocation worktree and sets the subprocess CWD;
    it defaults to ``workspace_root`` so an un-instrumented run is unchanged.

    Args:
        node: The pipeline node to execute.
        pipeline_config: Full pipeline configuration (provides ``ai_tool``).
        workspace_root: Root of the target workspace.
        model_mapping: Loaded model mapping dict.
        pipeline_id: Running pipeline identifier (for MCP config).
        predecessor_session_id: Session ID from the predecessor node for
            ``shared`` context continuation.
        upstream_input: Resolved output of the upstream node, used by the
            built-in ``noop`` ai_tool to echo input verbatim. Ignored for
            real AI tools (the upstream output reaches them via the shared
            session in ``--resume`` mode).
        node_run_id: Active node-run identifier used for streaming chunk
            tagging (persisted via ``_ChunkSink``) and forwarded to the
            mock-agent path. It is no longer forwarded to the MCP config --
            the spawn's entire node-identifying contract is the
            ``ARTALIZED_RUN_ID``/``ARTALIZED_NODE_ID``/``ARTALIZED_DB_PATH``
            env vars built by :func:`build_mcp_config`, which derives
            ``node_run_id`` server-side for the ``human_input`` tool's HITL
            context.
        run_id: Run identifier for output-chunk tagging. When provided
            alongside ``registry`` and ``node_run_id``, the agent subprocess
            streams stdout/stderr line by line (REQ-PIPELINE-048 AC-003).
        registry: Optional output stream registry; when provided, chunks are
            emitted to subscribers as the agent produces them, including
            across ``human_input`` pauses. When ``None``, the agent runs via
            the non-streaming ``subprocess.run`` path with unchanged behavior.
        db_path: State DB path forwarded to the MCP config as the
            ``ARTALIZED_DB_PATH`` env var (see :func:`build_mcp_config`) so
            the auto-wired MCP server resolves the node-run against the
            engine's database (required for ``human_input`` / ``write_draft``);
            also used directly to construct the streaming chunk sink's
            ``IdentityStore``.
        variable_scope: The ``run_variables`` scope key the node's
            ``write_output``/``read_input`` MCP tools must use, forwarded as
            ``ARTALIZED_VARIABLE_SCOPE``. Defaults to the effective run id;
            a node inside a subpipeline receives the sub-run's qualified
            namespace instead (bug-006).
        mcp_node_id: Identity override for the MCP spawn's ``ARTALIZED_NODE_ID``
            (REQ-PIPELINE-062 AC-002/AC-003). ``None`` (the default, every
            pre-existing call site) uses the node's own storage key,
            unchanged. A fan-out interior branch invocation passes its
            branch-qualified storage key instead so two branch instances of
            the same agent node write ``write_output`` to distinct
            variable-store scopes, closing the REQ-PIPELINE-033 arch-001 gap
            for interior agent nodes.
        interpolated_inputs: Resolved input values to interpolate into the
            prompt in place of the ``read_input`` round trip (REQ-PIPELINE-065
            AC-001/AC-002), from :func:`resolve_interpolated_inputs`. ``None``
            (every pre-existing call site) leaves the ``read_input``-based
            I/O manifest unchanged.

    Returns:
        Tuple of (stdout output, session_id). Session ID is extracted from
        the tool output if present; ``None`` otherwise.

    Raises:
        NodeExecutionError: If the AI tool exits with a non-zero exit code,
            if the node's ``prompt_file`` cannot be read, or if an interactive
            node exits without a single ``human_input`` interaction having
            been opened during the run (bug-009) — a dialogue-declaring node
            must not report clean success when the dialogue channel never
            started.
    """
    node = _with_prompt_file_contents(node, workspace_root)
    exec_cwd = exec_root if exec_root is not None else workspace_root
    effective_variable_scope = (
        variable_scope
        if variable_scope is not None
        else (run_id if run_id is not None else pipeline_id)
    )
    backend = _route_node(
        node,
        pipeline_config,
        run_id=run_id,
        node_run_id=node_run_id,
        db_path=db_path,
        registry=registry,
        route=single_shot_route,
        invocation_kind=invocation_kind,
    )
    return backend.run_agent_node(
        AgentInvocation(
            node=node,
            pipeline_config=pipeline_config,
            workspace_root=workspace_root,
            model_mapping=model_mapping,
            pipeline_id=pipeline_id,
            exec_cwd=exec_cwd,
            effective_variable_scope=effective_variable_scope,
            predecessor_session_id=predecessor_session_id,
            upstream_input=upstream_input,
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=db_path,
            invocation_kind=invocation_kind,
            engine_default_cache_ttl=engine_default_cache_ttl,
            registry=registry,
            mcp_node_id=mcp_node_id,
            interpolated_inputs=interpolated_inputs,
            named_inputs=named_inputs,
        )
    )


def execute_agent_router_node(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    workspace_root: Path,
    model_mapping: dict[str, str],
    pipeline_id: str,
    branch_keys: list[str],
    predecessor_session_id: str | None = None,
    node_run_id: str | None = None,
    upstream_input: str | None = None,
    run_id: str | None = None,
    db_path: "Path | None" = None,
    exec_root: "Path | None" = None,
    variable_scope: str | None = None,
    invocation_kind: str = "agent_router_node",
    engine_default_cache_ttl: CacheTtl | None = None,
    resolved_inputs: dict[str, str] | None = None,
    registry: StreamRegistry | None = None,
    single_shot_route: SingleShotRoute | None = None,
) -> str:
    """Execute an ``agent_router`` node using the built-in conditional check workflow.

    Invokes the AI tool with a structured prompt that asks the LLM to choose
    among ``branch_keys``. Downstream consumers declaring ``input:
    <node>.<chosen_key>`` are activated by the engine.

    Args:
        node: The pipeline node to execute.
        pipeline_config: Full pipeline configuration.
        workspace_root: Root of the target workspace (sets subprocess CWD).
        model_mapping: Loaded model mapping dict.
        pipeline_id: Running pipeline identifier (for MCP config).
        branch_keys: Valid response keys, derived from consumers' ``input``
            fields. The engine computes this once at startup.
        predecessor_session_id: Session ID for ``shared`` context.
        upstream_input: Resolved upstream output forwarded to the mock agent
            so branch-level conditions in the scenario YAML can inspect the
            incoming content (REQ-PLATFORM-018). Ignored for real AI tools.
        run_id: Run identifier forwarded to the MCP config (REQ-PIPELINE-033
            AC-001: ``ARTALIZED_RUN_ID``).
        db_path: State DB path forwarded to the MCP config (REQ-PIPELINE-033
            AC-001: ``ARTALIZED_DB_PATH``).
        variable_scope: ``run_variables`` scope key forwarded to the MCP config
            as ``ARTALIZED_VARIABLE_SCOPE``; defaults to the effective run id.
        resolved_inputs: The node's resolved ``input:`` values; a ``single_shot``
            agent_router node embeds them in its prompt (REQ-FEATURE-004).

    Returns:
        The chosen branch key (e.g. ``"yes"`` or ``"no"``).

    Raises:
        NodeExecutionError: If the AI tool fails or returns an unrecognised key.
    """
    assert node.additional_context is not None
    exec_cwd = exec_root if exec_root is not None else workspace_root
    effective_variable_scope = (
        variable_scope
        if variable_scope is not None
        else (run_id if run_id is not None else pipeline_id)
    )
    if not branch_keys:
        raise NodeExecutionError(
            f"Agent router node '{node.id}' has no downstream consumers; add at "
            f"least one node with 'input: {node.id}.<key>'"
        )
    backend = _route_node(
        node,
        pipeline_config,
        run_id=run_id,
        node_run_id=node_run_id,
        db_path=db_path,
        registry=registry,
        route=single_shot_route,
        invocation_kind=invocation_kind,
    )
    return backend.run_agent_router_node(
        AgentRouterInvocation(
            node=node,
            pipeline_config=pipeline_config,
            workspace_root=workspace_root,
            model_mapping=model_mapping,
            pipeline_id=pipeline_id,
            exec_cwd=exec_cwd,
            effective_variable_scope=effective_variable_scope,
            predecessor_session_id=predecessor_session_id,
            upstream_input=upstream_input,
            node_run_id=node_run_id,
            run_id=run_id,
            db_path=db_path,
            invocation_kind=invocation_kind,
            engine_default_cache_ttl=engine_default_cache_ttl,
            branch_keys=branch_keys,
            resolved_inputs=resolved_inputs,
        )
    )


def _wait_for_condition(condition: WatchCondition) -> str:
    """Block until the watch condition fires and return event metadata.

    This is a stub. Real condition monitoring is performed by the Artalized
    server watchdog, which signals the engine when a condition fires. The
    return value is event metadata (e.g. commit SHA, PR number) passed as
    output to the next node.

    Raises:
        NodeExecutionError: Always, until a concrete handler is wired in.
    """
    raise NodeExecutionError(
        f"Condition handler for '{condition.type}' is not yet implemented. "
        f"Condition monitoring is performed by the Artalized server watchdog."
    )


def execute_watch_node(node: PipelineNode) -> tuple[str, None]:
    """Execute a watch node by blocking until its configured condition fires.

    Called by the engine runner for mid-pipeline watch nodes. Entry-point
    watch nodes are activated externally (server watchdog) via
    ``activate_watch_node`` in engine.py and do not pass through this
    function during normal operation.

    Args:
        node: The watch node to execute. Must have a non-None ``watch_config``.

    Returns:
        Tuple of (event_metadata, None). ``event_metadata`` is passed as
        output to the next node. Session ID is always None for watch nodes.

    Raises:
        NodeExecutionError: If the condition handler fails or is unimplemented.
    """
    event_data = _wait_for_condition(node.watch_config.condition)
    return event_data, None


@contextlib.contextmanager
def _patched_copy_for_node(
    node: PipelineNode, workspace_root: Path, run_id: str, variable_scope: str | None
) -> Iterator[None]:
    """Overlay the node's run-scoped patched copy (REQ-PIPELINE-097), if it has one.

    Every execution of the node in the run -- a loop iteration, a fan-out
    instance, a retry -- passes through here, so each resolves the patched copy
    instead of the installed asset. A copy the engine would refuse fails the
    node rather than running any of it.
    """
    try:
        with node_patched_copy_overlay(workspace_root, run_id, node, variable_scope):
            yield
    except (PatchedCopyRefused, ShadowPackRootUnavailable) as refused:
        raise NodeExecutionError(str(refused)) from refused


def _refuse_changed_generated_runtime_paths(
    node: PipelineNode, pipeline_pack: str | None, directory: Path
) -> None:
    """Fail the node, leaving the run resumable, when a generated runtime path changed."""
    try:
        check_generated_runtime_paths(node, pipeline_pack, directory)
    except GeneratedRuntimePathChanged as refused:
        raise NodeExecutionError(str(refused)) from refused


def execute_node(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    workspace_root: Path,
    model_mapping: dict[str, str],
    pipeline_id: str,
    predecessor_session_id: str | None = None,
    branch_keys: list[str] | None = None,
    run_id: str | None = None,
    node_run_id: str | None = None,
    registry: StreamRegistry | None = None,
    upstream_input: str | None = None,
    db_path: Path | None = None,
    output_sink: dict[str, str] | None = None,
    exec_root: Path | None = None,
    variable_scope: str | None = None,
    mcp_node_id: str | None = None,
    interpolated_inputs: dict[str, str] | None = None,
    pipeline_pack: str | None = None,
    resolved_inputs: dict[str, str] | None = None,
    invocation_kind: str | None = None,
    engine_default_cache_ttl: CacheTtl | None = None,
    single_shot_route: SingleShotRoute | None = None,
) -> tuple[str, str | None]:
    """Dispatch a pipeline node to its type-specific executor.

    Args:
        node: The node to execute.
        pipeline_config: Full pipeline configuration.
        workspace_root: Root of the target workspace.
        model_mapping: Loaded model mapping dict.
        pipeline_id: Running pipeline identifier.
        predecessor_session_id: Session ID from the predecessor node for
            ``shared`` context continuation.
        branch_keys: Required for ``agent_router`` nodes -- the set of valid
            response values derived from consumers' ``input`` fields.
            Ignored for other node types.
        run_id: UUIDv7 run identifier forwarded to ``script`` and ``agent``
            node streaming.
        node_run_id: UUIDv7 node-run identifier forwarded to ``script`` and
            ``agent`` node streaming.
        registry: Output stream registry forwarded to ``script`` and ``agent``
            nodes; ignored for ``agent_router`` nodes.
        db_path: SQLite state DB path forwarded to interactive ``script`` nodes
            for dialog-channel pause/resume. Ignored for non-interactive nodes.
        output_sink: Optional mutable dict the script executors populate with
            the real ``stdout``/``stderr`` when a routing script node (one with
            an ``outputs_config``) is run. For such a node ``output`` is the
            matched channel key, so the caller reads the raw text from here to
            persist it in the node_run output_detail (REQ-PIPELINE-057 bug-001).
            Ignored for non-script and non-routing nodes.
        variable_scope: The ``run_variables`` scope key this node's MCP tools
            read and write under, forwarded as ``ARTALIZED_VARIABLE_SCOPE``.
            Distinct from ``run_id`` because a sub-run namespaces its variables
            per invocation while keeping the parent's real run id; defaults to
            ``run_id`` (then ``pipeline_id``) when the caller does not scope it.
        mcp_node_id: Identity override for an ``agent`` node's auto-wired MCP
            server spawn (``ARTALIZED_NODE_ID``), forwarded to
            :func:`execute_agent_node`. ``None`` (every pre-existing call site)
            leaves the node's own storage key in force; a fan-out interior
            branch invocation (REQ-PIPELINE-062 AC-002/AC-003) passes its
            branch-qualified storage key instead, so two branch instances of
            the same agent node never collide on ``write_output``. Ignored for
            every other node type.
        interpolated_inputs: Resolved input values to interpolate into an
            ``agent`` node's prompt (REQ-PIPELINE-065 AC-001/AC-002), from
            :func:`resolve_interpolated_inputs`. Forwarded to
            :func:`execute_agent_node`; ignored for every other node type.
        resolved_inputs: The node's fully resolved ``input:`` map
            (REQ-PIPELINE-028), forwarded to ``script`` nodes as the source
            for the
            REQ-PIPELINE-034 invocation channels (``ARTALIZED_INPUT_<name>``
            env vars, ``$ARTALIZED_INPUT_FILE``, ``invoke.args`` rendering).
            Ignored for other node types.
        invocation_kind: `node_run_usage` ledger classification for this
            invocation (REQ-PIPELINE-082, AC-001), forwarded to whichever
            AI-tool-invoking executor the node type dispatches to (``agent``,
            ``agent_router``); ignored for other node types. ``None`` (every
            pre-existing call site) leaves each executor's own default kind
            (``agent_node``/``agent_router_node``) in force. The engine passes an
            explicit kind for a re-invocation of a node run that already has
            a ledger row: ``output_schema_retry`` for an AC-008 retry
            attempt, ``review_reject_rerun`` for a review-rejected rerun, and
            ``watchdog_recovery`` for an Agent Watchdog recovery attempt.

    Returns:
        Tuple of (output, session_id). ``session_id`` is ``None`` for
        non-LLM nodes. For ``agent_router`` nodes, ``output`` is the chosen
        branch key.

    Raises:
        NodeExecutionError: If the node fails during execution, including when
            a sandboxed execution is terminated for exceeding a resource limit.
    """
    # Every node type's executor dispatches extension code through the sandbox,
    # so a wall-clock termination can surface from any of them. Translating it
    # once here -- rather than in each executor -- keeps a single place where a
    # limit breach becomes a node failure that names the limit.
    _refuse_changed_generated_runtime_paths(node, pipeline_pack, exec_root or workspace_root)
    with (
        _sandbox_limits_as_node_failure(node.id),
        _patched_copy_for_node(
            node, workspace_root, patched_copy_run_id(run_id, pipeline_id), variable_scope
        ),
    ):
        return _dispatch_node(
            node,
            pipeline_config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=predecessor_session_id,
            branch_keys=branch_keys,
            run_id=run_id,
            node_run_id=node_run_id,
            registry=registry,
            upstream_input=upstream_input,
            db_path=db_path,
            output_sink=output_sink,
            exec_root=exec_root,
            variable_scope=variable_scope,
            mcp_node_id=mcp_node_id,
            interpolated_inputs=interpolated_inputs,
            pipeline_pack=pipeline_pack,
            resolved_inputs=resolved_inputs,
            invocation_kind=invocation_kind,
            engine_default_cache_ttl=engine_default_cache_ttl,
            single_shot_route=single_shot_route,
        )


def _dispatch_node(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    workspace_root: Path,
    model_mapping: dict[str, str],
    pipeline_id: str,
    *,
    predecessor_session_id: str | None,
    branch_keys: list[str] | None,
    run_id: str | None,
    node_run_id: str | None,
    registry: StreamRegistry | None,
    upstream_input: str | None,
    db_path: Path | None,
    output_sink: dict[str, str] | None,
    exec_root: Path | None,
    variable_scope: str | None,
    resolved_inputs: dict[str, str] | None,
    mcp_node_id: str | None = None,
    interpolated_inputs: dict[str, str] | None = None,
    pipeline_pack: str | None = None,
    invocation_kind: str | None = None,
    engine_default_cache_ttl: CacheTtl | None = None,
    single_shot_route: SingleShotRoute | None = None,
) -> tuple[str, str | None]:
    """Route a node to its type-specific executor. See :func:`execute_node`."""
    if _STUB_RUN is not None:
        return _stub_dispatch_node(
            node,
            pipeline_config,
            workspace_root,
            pipeline_id,
            branch_keys=branch_keys,
            run_id=run_id,
            node_run_id=node_run_id,
            registry=registry,
            upstream_input=upstream_input,
            db_path=db_path,
            exec_root=exec_root,
            variable_scope=variable_scope,
            mcp_node_id=mcp_node_id,
            output_sink=output_sink,
            resolved_inputs=resolved_inputs,
        )

    if node.type == NodeType.SCRIPT:
        output = execute_script_node(
            node,
            workspace_root,
            run_id=run_id,
            node_run_id=node_run_id,
            registry=registry,
            upstream_input=upstream_input,
            db_path=db_path,
            output_sink=output_sink,
            exec_root=exec_root,
            pipeline_pack=pipeline_pack,
            resolved_inputs=resolved_inputs,
            pipeline_id=pipeline_id,
            repository_access=node_repository_access(pipeline_config, node),
            retry_budget_run_id=pipeline_config.retry_budget_run_id,
        )
        return output, None

    if node.type == NodeType.AGENT:
        agent_kwargs = {}
        if invocation_kind is not None:
            agent_kwargs["invocation_kind"] = invocation_kind
        return execute_agent_node(
            node,
            pipeline_config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id,
            upstream_input=upstream_input,
            node_run_id=node_run_id,
            run_id=run_id,
            registry=registry,
            db_path=db_path,
            exec_root=exec_root,
            variable_scope=variable_scope,
            mcp_node_id=mcp_node_id,
            interpolated_inputs=interpolated_inputs,
            engine_default_cache_ttl=engine_default_cache_ttl,
            named_inputs=resolved_inputs,
            single_shot_route=single_shot_route,
            **agent_kwargs,
        )

    if node.type == NodeType.AGENT_ROUTER:
        agent_router_kwargs = {}
        if invocation_kind is not None:
            agent_router_kwargs["invocation_kind"] = invocation_kind
        branch_key = execute_agent_router_node(
            node,
            pipeline_config,
            workspace_root,
            model_mapping,
            pipeline_id,
            branch_keys or [],
            predecessor_session_id,
            node_run_id=node_run_id,
            upstream_input=upstream_input,
            run_id=run_id,
            db_path=db_path,
            exec_root=exec_root,
            variable_scope=variable_scope,
            engine_default_cache_ttl=engine_default_cache_ttl,
            resolved_inputs=resolved_inputs,
            registry=registry,
            single_shot_route=single_shot_route,
            **agent_router_kwargs,
        )
        return branch_key, None

    if node.type == NodeType.WATCH:
        return execute_watch_node(node)

    raise NodeExecutionError(f"Unknown node type: {node.type}")
