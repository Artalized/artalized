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

"""Out-of-band invocation of a pack-declared client-facing capability handler.

A capability handler runs *outside* any pipeline run: there is no DAG, no run
row, no node-run state and no upstream node. It is a plain request/response
call, so it is executed here rather than through the pipeline node executors,
which carry run-lifecycle semantics (output-channel routing, streaming
registries, dialog channels, combined stdout+stderr) that a capability does not
have and must not inherit. In particular a handler's result must stay separable
from its diagnostics: the node executors return ``stdout + stderr`` combined,
which would let one logged warning corrupt a JSON result.

The handler contract is therefore deliberately narrow:

- The request parameters arrive as a JSON object on **stdin**.
- The result is a JSON document written to **stdout**.
- Anything on **stderr** is diagnostics, surfaced only when the handler fails.
- A non-zero exit means the handler failed.

Agent-backed handlers reach the same contract through the AI tool's stdout,
resolved via the pack's shipped binding for the capability -- or, when the pack
ships no binding for it, implicitly to `<own pack>:<contract>` with the AI tool
from the pack manifest, the same resolution the install gate accepts.

A handler is pack-contributed code, so it is untrusted exactly as a script
node's body is. It therefore crosses the same boundary
(:mod:`artalized_pipeline.sandbox`) as every other host-executed extension:
confined to the one workspace it serves, with no host environment, no network,
and the operator's configured resource limits applied. Being invoked out of band buys a
capability handler no exemption -- the contract above describes how its result
is *carried*, never how much of the host it may touch.

This module is engine-internal: the server reaches it only through the
`artalized-engine capability-invoke` CLI subcommand, never by import.
"""

import json
import tempfile
from dataclasses import replace
from pathlib import Path

from .binding import (
    Binding,
    BindingValidationError,
    load_binding,
)
from .engine_config import load_sandbox_settings
from .model_mapping import ModelMappingError, load_model_mapping
from .models import AgentEnvironment, NodeType, PipelineConfig, PipelineNode
from .pack_capabilities import (
    DEFAULT_CAPABILITY_BINDING_PROFILE,
    CapabilityDeclarationError,
    HandlerType,
    PackCapability,
    PackManifestError,
    deployed_pack_root,
    find_pack_capability,
    load_pack_capabilities,
    pack_manifest_ai_tool,
    resolve_capability_binding,
    resolve_handler_script,
    resolve_handler_workflow,
)
from .pack_resolution import pack_read_grants, split_pack_address
from .runner import NodeExecutionError, execute_agent_node
from .sandbox import (
    SandboxLimitExceeded,
    SandboxPolicy,
    SandboxUnavailableError,
    describe_setup_failure,
    run_extension,
)

# Wall-clock budget for one handler invocation. A capability serves an
# interactive client request, so a handler that hangs must fail rather than
# hold the caller open indefinitely.
DEFAULT_HANDLER_TIMEOUT_SECONDS = 60


class CapabilityInvocationError(Exception):
    """Raised when a capability cannot be served.

    ``code`` is a stable, machine-readable classification the server forwards
    into its error envelope, so a client can branch on the failure without
    pattern-matching prose.
    """

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


def _load_declaration(workspace_root: Path, pack_name: str, capability_name: str) -> PackCapability:
    """Resolve one declared capability in an installed pack, or fail with a code."""
    pack_root = deployed_pack_root(workspace_root, pack_name)
    if not pack_root.is_dir():
        raise CapabilityInvocationError(
            "pack_not_installed",
            f"Pack '{pack_name}' is not installed in workspace {workspace_root}",
        )
    try:
        capabilities = load_pack_capabilities(workspace_root, pack_name)
    except CapabilityDeclarationError as exc:
        raise CapabilityInvocationError("invalid_declaration", str(exc)) from exc
    capability = find_pack_capability(capabilities, capability_name)
    if capability is None:
        declared = ", ".join(entry.name for entry in capabilities) or "none"
        raise CapabilityInvocationError(
            "capability_not_declared",
            f"Pack '{pack_name}' declares no capability {capability_name!r}. Declared: {declared}",
        )
    return capability


def _parse_handler_result(raw: str, capability: PackCapability) -> object:
    """Parse a handler's stdout as the capability's JSON result."""
    stripped = raw.strip()
    if not stripped:
        raise CapabilityInvocationError(
            "invalid_handler_output",
            f"Capability {capability.name!r} handler produced no output; a handler "
            "must write its result to stdout as a JSON document",
        )
    try:
        return json.loads(stripped)
    except json.JSONDecodeError as exc:
        raise CapabilityInvocationError(
            "invalid_handler_output",
            f"Capability {capability.name!r} handler did not produce valid JSON on stdout: {exc}",
        ) from exc


def _handler_policy(
    workspace_root: Path, timeout: int, script: Path | None = None, *, home_dir: Path
) -> SandboxPolicy:
    """Build the deny-by-default confinement policy for one handler run.

    The handler serves a client request against a single workspace, so that
    workspace is the whole of its reach. No network grant, no injected secret
    and no host path beyond the base runtime is added.

    One exception, and it is the narrowest one available: a handler belonging to
    a first-party pack is never installed into the workspace, so its script
    lives under the platform pack source and is simply not present inside the
    sandbox. It gets a read-only bind of its own pack directory -- the same
    grant, from the same rule, a pipeline node's pack script gets
    (REQ-PLATFORM-031 AC-004). Nothing above the pack, and no sibling pack.

    The operator's configured CPU and memory limits apply. The wall-clock limit is
    the caller's handler budget: a capability holds an interactive client open, so
    it must fail in seconds, while a pipeline node may run without a limit.

    ``home_dir`` is the handler's scratch ``HOME``; it must lie outside the
    workspace so a handler that writes under ``$HOME`` cannot dirty the
    repository.
    """
    settings = load_sandbox_settings(workspace_root)
    return SandboxPolicy.for_execution(
        workspace_root,
        home_dir=home_dir,
        limits=replace(settings.limits, wall_clock_seconds=timeout),
        readable_paths=pack_read_grants(workspace_root, script),
    )


def _invoke_script_handler(
    workspace_root: Path,
    pack_name: str,
    capability: PackCapability,
    params: dict,
    timeout: int,
) -> str:
    """Run a script handler confined to its workspace and return its stdout.

    stdout and stderr are captured separately so the result stays clean of any
    diagnostics the handler logs, and the handler's own stderr is what the
    failure message reports. The handler is pack-contributed code, so it runs
    through the extension sandbox rather than directly on the host.
    """
    script = resolve_handler_script(deployed_pack_root(workspace_root, pack_name), capability)
    if script is None:
        raise CapabilityInvocationError(
            "handler_missing",
            f"Capability {capability.name!r} handler script "
            f"{capability.handler.path!r} is missing from the installed pack "
            f"'{pack_name}'",
        )
    settings = load_sandbox_settings(workspace_root)
    try:
        with tempfile.TemporaryDirectory(prefix="artalized-handler-home-") as handler_home:
            completed = run_extension(
                [str(script)],
                _handler_policy(workspace_root, timeout, script, home_dir=Path(handler_home)),
                enforced=settings.enforced,
                input_text=json.dumps(params),
            )
    except SandboxLimitExceeded as exc:
        if exc.limit == "wall_clock":
            raise CapabilityInvocationError(
                "handler_timeout",
                f"Capability {capability.name!r} handler exceeded its {timeout}s budget",
            ) from exc
        raise CapabilityInvocationError(
            "handler_failed",
            f"Capability {capability.name!r} handler {exc.ending}",
        ) from exc
    except SandboxUnavailableError as exc:
        raise CapabilityInvocationError("sandbox_unavailable", str(exc)) from exc
    except OSError as exc:
        raise CapabilityInvocationError(
            "handler_failed",
            f"Capability {capability.name!r} handler could not be executed: {exc}",
        ) from exc
    setup_failure = describe_setup_failure(completed.returncode, completed.stderr or "")
    if setup_failure is not None:
        # A namespace that could not be built is a host configuration problem,
        # never a bug in the pack's handler, so it must not be reported as one.
        raise CapabilityInvocationError(
            "sandbox_unavailable",
            f"Capability {capability.name!r} handler could not be started: the "
            f"extension sandbox failed to initialise ({setup_failure})",
        )
    if completed.returncode != 0:
        raise CapabilityInvocationError(
            "handler_failed",
            f"Capability {capability.name!r} handler exited with code "
            f"{completed.returncode}: {completed.stderr.strip()}",
        )
    return completed.stdout


def _invoke_agent_handler(
    workspace_root: Path,
    pack_name: str,
    capability: PackCapability,
    params: dict,
    binding_profile: str,
) -> str:
    """Run an agent handler through its resolved workflow and return its stdout.

    Which workflow that is comes from :func:`resolve_capability_binding`, the
    one rule the install gate also applies -- so this path can only refuse what
    the gate would already have refused at install. A shipped binding stays
    authoritative for the AI tool and for any contract it does map, while a
    contract it does not map falls back to `<own pack>:<contract>`, the same
    fallback a pack shipping no binding at all takes.
    """
    contract = capability.handler.contract or ""
    try:
        resolution = resolve_capability_binding(
            deployed_pack_root(workspace_root, pack_name),
            pack_name,
            capability,
            binding_profile,
            workspace_root,
        )
    except PackManifestError as exc:
        raise CapabilityInvocationError("handler_missing", str(exc)) from exc
    if resolution.error is not None:
        raise CapabilityInvocationError(
            "handler_missing",
            f"Capability {capability.name!r} {resolution.error}",
        )
    binding: Binding | None = None
    if not resolution.implicit:
        try:
            binding = load_binding(workspace_root, capability.name, binding_profile, pack_name)
        except BindingValidationError as exc:
            raise CapabilityInvocationError("handler_missing", str(exc)) from exc
    skill = resolve_handler_workflow(pack_name, capability, binding.resolve if binding else None)
    if not skill:
        raise CapabilityInvocationError(
            "handler_missing",
            f"Capability {capability.name!r} agent handler names no contract, so "
            f"there is nothing to resolve to a workflow",
        )
    # REQ-PIPELINE-069: a shipped binding that omits 'ai_tool' inherits it
    # from the pack manifest too -- the same fallback the implicit
    # (no-binding) path already takes via `resolution.ai_tool`. A binding
    # only needs to restate 'ai_tool' when it genuinely differs.
    ai_tool = None
    if binding is not None:
        ai_tool = binding.ai_tool
    if not ai_tool:
        ai_tool = resolution.ai_tool or pack_manifest_ai_tool(
            deployed_pack_root(workspace_root, pack_name)
        )
    if not ai_tool:
        raise CapabilityInvocationError(
            "handler_missing",
            f"Capability {capability.name!r} resolves implicitly to {skill!r} but "
            f"pack '{pack_name}' declares no AI tool to run it with",
        )
    # REQ-PLATFORM-046: normalize `contract` to its fully pack-qualified
    # `<pack>:<name>` form, mirroring what pipeline startup resolution
    # (`_resolve_contract_references`) does for a pipeline node's contract --
    # a capability handler is invoked directly, outside `validate_pipeline_startup`,
    # so nothing else performs that normalization here. Every later
    # `load_contract` call (output-schema resolution during execution) then
    # resolves unambiguously with no separate pack argument to thread.
    contract_split = split_pack_address(contract)
    contract_pack = contract_split[0] if contract_split is not None else pack_name
    qualified_contract = contract if contract_split is not None else f"{pack_name}:{contract}"
    node = PipelineNode(
        id=f"capability:{capability.name}",
        type=NodeType.AGENT,
        contract=qualified_contract,
        skill=skill,
        pack=contract_pack,
    )
    config = PipelineConfig(
        id=capability.name,
        nodes=[node],
        ai_tool=ai_tool,
        binding_profile=binding_profile,
        # No pipeline exists to declare an environment, and an implicitly resolved
        # handler runs as a `/skill` slash command that only resolves when project
        # skills load, so the handler keeps the ambient environment it always had
        # (REQ-PIPELINE-117 changes the default of a pipeline, not of this handler).
        agent_environment=AgentEnvironment.AMBIENT,
        streaming=binding.streaming if binding else False,
        thinking_budget_tokens=binding.thinking_budget_tokens if binding else 0,
    )
    try:
        mapping = load_model_mapping(workspace_root)
        output, _session_id = execute_agent_node(
            node,
            config,
            workspace_root,
            mapping,
            capability.name,
            upstream_input=json.dumps(params),
        )
    except (NodeExecutionError, ModelMappingError) as exc:
        raise CapabilityInvocationError(
            "handler_failed",
            f"Capability {capability.name!r} agent handler failed: {exc}",
        ) from exc
    return output


def invoke_capability(
    workspace_root: Path,
    pack_name: str,
    capability_name: str,
    params: dict | None = None,
    *,
    binding_profile: str = DEFAULT_CAPABILITY_BINDING_PROFILE,
    timeout: int = DEFAULT_HANDLER_TIMEOUT_SECONDS,
) -> dict:
    """Invoke a pack-declared capability handler and return its envelope.

    Both capability kinds invoke identically. A ``subscribe`` capability's
    initial snapshot and each of its watch-driven updates are the *same*
    handler call as a ``query``; only the server's fan-out differs. Keeping one
    invocation path here is what makes the server side of the subscription a
    matter of when to call, never how.

    Args:
        workspace_root: Root of the workspace the pack is installed in.
        pack_name: Pack declaring the capability.
        capability_name: Capability to invoke.
        params: Request parameters delivered to the handler as a JSON object on
            stdin. ``None`` is delivered as an empty object.
        binding_profile: Binding profile an agent handler resolves under.
        timeout: Wall-clock budget for one script-handler invocation.

    Returns:
        ``{"pack", "capability", "kind", "result"}`` where ``result`` is the
        handler's parsed JSON output.

    Raises:
        CapabilityInvocationError: When the pack, the capability or its handler
            cannot be resolved, or the handler fails or returns non-JSON.
    """
    capability = _load_declaration(workspace_root, pack_name, capability_name)
    effective_params = params if params is not None else {}
    if capability.handler.type is HandlerType.SCRIPT:
        raw = _invoke_script_handler(
            workspace_root, pack_name, capability, effective_params, timeout
        )
    else:
        raw = _invoke_agent_handler(
            workspace_root, pack_name, capability, effective_params, binding_profile
        )
    return {
        "pack": pack_name,
        "capability": capability.name,
        "kind": capability.kind.value,
        "result": _parse_handler_result(raw, capability),
    }
