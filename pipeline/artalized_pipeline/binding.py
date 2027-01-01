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

"""Binding and contract resolution for the pipeline binding layer (REQ-PIPELINE-039).

The binding layer decouples a pipeline's DAG structure from the workflow
implementations that satisfy its nodes' contracts. A pipeline declares only
``contract: <name>`` on each workflow/agent_router node; a binding file
(``<pipeline>.<profile>.binding.yaml`` in ``.artalized/bindings/``) maps each
contract to a concrete ``<pack>:<workflow>`` reference and selects the
executable (``ai_tool``) for the run.

A binding file is only needed where the mapping is not the identity: a
contract with no binding entry resolves to ``<the pipeline's own pack>:<contract
name>``, with ``ai_tool`` taken from the pack manifest. The binding layer
therefore costs nothing until a pack genuinely offers alternative
implementations.

This module owns the file formats, the parsers, and the startup validation
logic. It deliberately knows nothing about the pipeline engine internals --
the engine calls :func:`resolve_pipeline_binding` once during
``validate_pipeline_startup`` to populate ``PipelineConfig.ai_tool`` and each
workflow/agent_router node's ``skill`` field from the active binding.
"""

import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .config_root import config_root
from .output_schema import OutputField, OutputSchemaError, parse_output_schema
from .pack_resolution import (
    list_workspace_artifacts,
    pack_of_pipeline_path,  # noqa: F401 -- re-exported for existing importers
    resolve_pack_directory,
    resolve_pack_file,
    resolve_workspace_artifact,
    split_pack_address,
)
from .patched_assets import overlay_contract_file

# `pack_of_pipeline_path` moved to `pack_resolution` (REQ-PLATFORM-046) --
# its natural home, shared with the server's mirror -- and is imported above
# rather than redefined, so `from .binding import pack_of_pipeline_path`
# keeps working unchanged for every existing caller.

# Directories a pack ships its own contracts, mock workflows and binding
# profiles into, resolved through the pack's own namespace (REQ-PLATFORM-046):
# `resolve_pack_file(workspace_root, pack_name, directory, filename)`. A flat
# `.artalized/<directory>/<filename>` file is a workspace-level operator
# override that wins for every pack (`resolve_workspace_artifact`) -- the
# only place a workspace-level file shadows a pack artifact.
_BINDINGS_DIRECTORY = "bindings"
# The pseudo-pack a binding maps a contract into to run a scripted mock workflow
# instead of an agent skill (no pack of that name is ever installed).
MOCK_WORKFLOW_PACK = "mock"
_CONTRACTS_DIRECTORY = "contracts"
_MOCK_WORKFLOWS_DIRECTORY = "mock-workflows"


def _split_qualified_name(reference: str) -> tuple[str, str] | None:
    """Split a possibly pack-qualified artifact reference into (pack, bare name).

    ``reference`` is a contract name, a binding-profile pipeline id, or a mock
    workflow name -- any of the identifiers this module resolves through a
    pack's own namespace. A ``<pack>:<name>`` address splits into its two
    parts; a bare name (no colon) is not pack-qualified and returns ``None``,
    letting the caller supply the pipeline's own pack as the implicit choice
    (REQ-PLATFORM-046 AC-003).

    Shares the pack-name character class and address grammar with every other
    pack address in the codebase (:func:`pack_resolution.split_pack_address`)
    rather than reimplementing a second, possibly-looser one.
    """
    split = split_pack_address(reference)
    if split is None:
        return None
    pack, relative_parts = split
    return pack, "/".join(relative_parts)


def _resolve_pack_scoped_artifact(
    workspace_root: Path,
    directory: str,
    reference: str,
    own_pack: str | None,
    filename_for,
) -> Path | None:
    """Resolve a pack-scoped workspace artifact reference to a file, or None.

    ``reference`` may be pack-qualified (``<pack>:<name>``) or bare. A bare
    reference resolves against ``own_pack`` -- the pipeline's own pack -- when
    one is given; with no pack to resolve against (neither qualified nor
    ``own_pack``), only the flat workspace override can answer it.

    ``filename_for`` maps the bare name to the on-disk filename (contracts and
    mock workflows append a fixed suffix; bindings additionally fold in a
    profile), so this one lookup shape serves all three artifact kinds.

    The flat ``.artalized/<directory>/<filename>`` override always wins, for
    every pack, ahead of any pack-scoped lookup (REQ-PLATFORM-046 AC-004).
    """
    qualified = _split_qualified_name(reference)
    pack, bare = qualified if qualified is not None else (own_pack, reference)
    filename = filename_for(bare)
    override = resolve_workspace_artifact(workspace_root, directory, filename)
    if override is not None:
        return override
    if pack is None:
        return None
    return resolve_pack_file(workspace_root, pack, directory, filename)


class BindingValidationError(Exception):
    """Raised when a binding or contract file is missing, malformed, or inconsistent."""


@dataclass
class Binding:
    """Parsed binding file content.

    A binding wires a pipeline's contracts to concrete workflow
    implementations for a single profile. The same pipeline may have
    multiple bindings (one per profile -- e.g. ``default``, ``mock``,
    user-defined ``staging``).

    ``ai_tool`` is ``None`` when the binding file declares no ``ai_tool``
    (REQ-PIPELINE-069). A binding that exists only to carry a runtime value
    such as ``streaming`` need not restate the executable: the caller
    resolving a binding for a pack pipeline (:func:`_resolve_binding_for_pipeline`
    in ``engine.py``) falls back to the owning pack's manifest, exactly as it
    does when the pipeline ships no binding file at all. A pipeline outside
    any pack has no manifest to fall back to, so an ``ai_tool``-less binding
    there is refused at startup rather than silently unresolved.

    ``streaming`` is the per-binding capability flag: when ``True`` the engine
    invokes the agent tool with a streaming output format and emits incremental
    reasoning/tool-call events as they arrive. When absent or ``False`` the
    engine uses the current blocking invocation. Defaults to ``False`` so every
    pre-existing binding keeps the blocking behavior. ``streaming_declared``
    records whether the binding file actually named the key, distinct from a
    binding that omits it and lands on the same ``False`` default -- the
    startup resolution-layer report (REQ-PIPELINE-069 AC-003) needs to tell
    those two apart.

    ``thinking_budget_tokens`` is the per-binding extended-thinking budget: when
    greater than ``0`` the engine invokes the agent tool with extended thinking
    enabled at that token budget, so the agent's reasoning surfaces alongside its
    text and tool activity. ``0`` (the default) leaves thinking off, keeping
    every pre-existing binding's behavior unchanged. ``thinking_budget_declared``
    mirrors ``streaming_declared`` for this field.
    """

    pipeline: str
    profile: str
    ai_tool: str | None = None
    resolve: dict[str, str] = field(default_factory=dict)
    streaming: bool = False
    thinking_budget_tokens: int = 0
    streaming_declared: bool = False
    thinking_budget_declared: bool = False


@dataclass
class Contract:
    """Parsed contract file content.

    A contract declares the stable interface a workflow must satisfy:
    its input naming (optionally typed), its typed ``output`` schema, and the
    MCP tools it is expected to invoke. The contract serves as the shared
    reference identifier between pipelines (which declare ``contract:
    <name>``) and workflows (which implement the contract under the
    configured ``<pack>:<workflow>`` reference). ``output`` is a typed schema
    map of ``key -> OutputField``; an empty map means the contract declares
    no outputs.

    ``input`` mirrors two accepted declaration forms (REQ-PIPELINE-053):

    - Legacy bare-string form (``"input": "text"``): ``input`` holds the
      parameter name, ``input_schema`` stays empty. Untyped -- a node wiring
      this contract must supply the named key, but no type-compatibility
      check runs against it.
    - Typed form (``"input": {"text": {"type": "string"}}``), parsed by the
      same schema machinery as ``output``: ``input_schema`` holds the parsed
      fields keyed by declared input name, and ``input`` stays ``None``. Every
      key in ``input_schema`` is a required, exact-match parameter name a
      wiring node must supply, exactly like the legacy single-name form
      generalized to any number of declared keys.

    A contract declares at most one of the two forms; a node's declared input
    names are ``set(input_schema)`` when non-empty, otherwise ``{input}`` when
    ``input`` is set, otherwise empty (no declared input).
    """

    name: str
    input: str | None = None
    input_schema: dict[str, OutputField] = field(default_factory=dict)
    output: dict[str, OutputField] = field(default_factory=dict)
    description: str | None = None
    tools: list[str] = field(default_factory=list)


def describe_missing_artifact(directory: str, filename: str, pack: str | None = None) -> str:
    """Explain where a pack-scoped artifact was looked for and not found.

    Naming only the workspace override path would mislead: the file is
    expected either as an operator override in the workspace or under the
    resolving pack's own namespace. When *pack* is known (the reference was
    pack-qualified, or a pipeline's own pack supplied the implicit choice) it
    is named specifically, so an operator knows which one pack's directory to
    fix. ``None`` means no pack could be determined at all -- an unqualified
    reference outside any pack -- in which case only the override path is
    actionable.
    """
    override = f"expected it at .artalized/{directory}/{filename} in the workspace"
    if pack is None:
        return override
    return f"{override}, or as {directory}/{filename} in pack '{pack}'"


def binding_filename(pipeline_id: str, profile: str) -> str:
    """Return the bare filename a (pipeline, profile) binding is stored under."""
    return f"{pipeline_id}.{profile}.binding.yaml"


def binding_file_path(
    workspace_root: Path,
    pipeline_id: str,
    profile: str,
    own_pack: str | None = None,
) -> Path:
    """Return the binding file that answers a (pipeline, profile) pair.

    ``pipeline_id`` may be pack-qualified (``<pack>:<id>``) to name a binding
    that lives in a pack other than the one resolving it; a bare id resolves
    against ``own_pack`` -- typically the pipeline's own pack, computed once
    via :func:`pack_of_pipeline_path` -- when one is given (REQ-PLATFORM-046
    AC-003). The flat ``.artalized/bindings/<pipeline>.<profile>.binding.yaml``
    workspace override always wins, for every pack (AC-004). The workspace
    path is returned when nothing resolves, so a "binding file missing"
    message names the location an operator would create it in.

    Args:
        workspace_root: Root of the target workspace.
        pipeline_id: Pipeline identifier as declared in the pipeline YAML,
            optionally pack-qualified.
        profile: Binding profile name (e.g. ``default``, ``mock``).
        own_pack: The pack a bare ``pipeline_id`` resolves against. ``None``
            when the pipeline lives outside any pack.

    Returns:
        Absolute path; the file is not guaranteed to exist.
    """
    resolved = _resolve_pack_scoped_artifact(
        workspace_root,
        _BINDINGS_DIRECTORY,
        pipeline_id,
        own_pack,
        lambda bare: binding_filename(bare, profile),
    )
    if resolved is not None:
        return resolved
    qualified = _split_qualified_name(pipeline_id)
    bare_id = qualified[1] if qualified is not None else pipeline_id
    return config_root(workspace_root) / _BINDINGS_DIRECTORY / binding_filename(bare_id, profile)


def contract_file_path(
    workspace_root: Path, contract_name: str, own_pack: str | None = None
) -> Path:
    """Return the contract file that answers *contract_name*.

    ``contract_name`` may be pack-qualified (``<pack>:<name>``); a bare name
    resolves against ``own_pack`` when one is given (REQ-PLATFORM-046 AC-002
    / AC-003). Layered exactly as :func:`binding_file_path`: the flat
    workspace override wins, then the resolving pack's own ``contracts/``
    directory.

    While a node executes under a run-scoped patched copy of its assets
    (REQ-PIPELINE-097), that node's own contract resolves to the patched file.
    """
    patched = overlay_contract_file(contract_name)
    if patched is not None:
        return patched
    resolved = _resolve_pack_scoped_artifact(
        workspace_root,
        _CONTRACTS_DIRECTORY,
        contract_name,
        own_pack,
        lambda bare: f"{bare}.json",
    )
    if resolved is not None:
        return resolved
    return config_root(workspace_root) / _CONTRACTS_DIRECTORY / f"{contract_name}.json"


def pack_manifest_ai_tool(workspace_root: Path, pack: str) -> str | None:
    """Return the ``ai_tool`` a deployed pack declares in its manifest.

    A pack that ships no binding file for a pipeline has no per-pipeline
    place to name the executable, so it declares one for the whole pack in
    its ``manifest.json`` -- read from the installed pack namespace, or from
    the platform pack source for a first-party pack. An explicit binding's
    ``ai_tool`` still wins wherever a binding file exists.

    A manifest that cannot be read or parsed is a different operator problem
    from one that simply declares no tool -- a truncated copy or a wrong file
    mode must not be reported as a missing key the operator can see is
    present -- so those cases raise with the underlying cause instead of
    collapsing into ``None``.

    Args:
        workspace_root: Root of the target workspace.
        pack: Bare pack directory name.

    Returns:
        The declared tool, or ``None`` when the manifest is absent or
        declares no non-empty ``ai_tool``.

    Raises:
        BindingValidationError: When the manifest exists but cannot be read,
            is not valid JSON, or is not a JSON object.
    """
    manifest_path = resolve_pack_file(workspace_root, pack, "manifest.json")
    if manifest_path is None:
        return None
    try:
        with manifest_path.open() as f:
            manifest = json.load(f)
    except OSError as exc:
        raise BindingValidationError(f"{manifest_path} cannot be read: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise BindingValidationError(f"{manifest_path} is not valid JSON: {exc}") from exc
    if not isinstance(manifest, dict):
        raise BindingValidationError(
            f"{manifest_path} must contain a JSON object, got {type(manifest).__name__}"
        )
    declared = manifest.get("ai_tool")
    if not isinstance(declared, str) or not declared.strip():
        return None
    return declared.strip()


def resolve_ai_tool(
    workspace_root: Path, pipeline_id: str, profile: str, own_pack: str | None
) -> str | None:
    """The ``ai_tool`` a pipeline resolves under *profile*, read without validating or reporting anything.

    The binding file's ``ai_tool`` when the profile's binding declares one, else the owning
    pack's manifest ``ai_tool``, as the layered resolution of ``_resolve_binding_for_pipeline``
    decides it. ``None`` when nothing declares one or a layer cannot be read; the startup that
    owns those problems reports them. Lets a walk over a subpipeline know its backend (the
    engine-provided ``engine.assistant`` setting, REQ-PIPELINE-144) before that subpipeline starts.
    """
    ai_tool: str | None = None
    try:
        if profile in list_binding_profiles(workspace_root, pipeline_id, own_pack):
            ai_tool = load_binding(workspace_root, pipeline_id, profile, own_pack).ai_tool
        if ai_tool is None and own_pack is not None:
            ai_tool = pack_manifest_ai_tool(workspace_root, own_pack)
    except BindingValidationError:
        ai_tool = None
    return ai_tool


def list_binding_profiles(
    workspace_root: Path, pipeline_id: str, own_pack: str | None = None
) -> list[str]:
    """Return every profile available for ``pipeline_id`` in the workspace.

    Scans every layer a binding resolves through -- the flat
    ``.artalized/bindings/`` operator-override directory, and ``own_pack``'s
    own ``bindings/`` directory when one is given (REQ-PLATFORM-046) -- for
    files matching ``<pipeline_id>.<profile>.binding.yaml`` and returns the
    profile names in sorted order. Used by the ``pipeline.bindings.list``
    WebSocket command (REQ-PIPELINE-039 OQ-003).

    Args:
        workspace_root: Root of the target workspace.
        pipeline_id: Pipeline identifier.
        own_pack: The pack whose own ``bindings/`` directory is scanned
            alongside the workspace override. ``None`` when the pipeline
            lives outside any pack -- only the override layer is scanned.

    Returns:
        Sorted list of profile names; empty when no bindings exist.
    """
    prefix = f"{pipeline_id}."
    suffix = ".binding.yaml"
    profiles: set[str] = set()
    names = list(list_workspace_artifacts(workspace_root, _BINDINGS_DIRECTORY))
    if own_pack is not None:
        pack_dir = resolve_pack_directory(workspace_root, own_pack, _BINDINGS_DIRECTORY)
        if pack_dir is not None:
            names.extend(entry.name for entry in pack_dir.iterdir() if entry.is_file())
    for name in names:
        if not name.startswith(prefix) or not name.endswith(suffix):
            continue
        profile = name[len(prefix) : -len(suffix)]
        if profile:
            profiles.add(profile)
    return sorted(profiles)


def resolve_contract_reference(
    declared_contract: str, pack: str | None, binding: Binding | None
) -> str | None:
    """Resolve one declared contract to its ``<pack>:<workflow>`` reference.

    The single rule every consumer of a binding applies, so the engine's
    startup resolution and any tool that has to name the skill a node runs
    (the editor's Open skill) cannot drift apart. An explicit
    ``binding.resolve`` entry, keyed by the contract exactly as the node
    declares it, always wins. Otherwise the contract resolves into its own
    pack when it is pack-qualified, else into the pipeline's own pack.

    Args:
        declared_contract: The contract exactly as the node declares it.
        pack: Bare pack owning the pipeline, or ``None`` outside any pack.
        binding: The loaded binding, or ``None`` when none applies.

    Returns:
        The resolved reference, or ``None`` when the contract has no entry and
        no pack to resolve into.
    """
    explicit = binding.resolve.get(declared_contract) if binding else None
    if explicit:
        return explicit
    split = split_pack_address(declared_contract)
    if split is not None:
        contract_pack, relative_parts = split
        return f"{contract_pack}:{'/'.join(relative_parts)}"
    if pack is None:
        return None
    return f"{pack}:{declared_contract}"


def missing_binding_message(
    pipeline_id: str,
    profile: str,
    pack: str | None,
    bare_pipeline_id: str | None = None,
) -> str:
    """Return the shared "Binding file missing" wording for a pipeline/profile."""
    return (
        f"Binding file missing for pipeline '{pipeline_id}' profile "
        f"'{profile}': "
        + describe_missing_artifact(
            _BINDINGS_DIRECTORY,
            binding_filename(bare_pipeline_id or pipeline_id, profile),
            pack,
        )
    )


def load_binding(
    workspace_root: Path,
    pipeline_id: str,
    profile: str,
    own_pack: str | None = None,
) -> Binding:
    """Load and parse a binding file from the workspace.

    Args:
        workspace_root: Root of the target workspace.
        pipeline_id: Pipeline identifier the binding applies to, optionally
            pack-qualified (``<pack>:<id>``).
        profile: Binding profile name.
        own_pack: The pack a bare ``pipeline_id`` resolves against. ``None``
            when the pipeline lives outside any pack.

    Returns:
        Parsed :class:`Binding`.

    Raises:
        BindingValidationError: If the file is absent, unreadable, malformed,
            or its ``pipeline``/``profile`` fields disagree with the requested
            identifiers.
    """
    path = binding_file_path(workspace_root, pipeline_id, profile, own_pack)
    qualified = _split_qualified_name(pipeline_id)
    resolving_pack, bare_pipeline_id = (
        qualified if qualified is not None else (own_pack, pipeline_id)
    )
    if not path.exists():
        raise BindingValidationError(
            missing_binding_message(pipeline_id, profile, resolving_pack, bare_pipeline_id)
        )
    try:
        with path.open() as f:
            raw = yaml.safe_load(f)
    except (OSError, yaml.YAMLError) as exc:
        raise BindingValidationError(f"Binding file '{path}' could not be read: {exc}") from exc
    if not isinstance(raw, dict) or "binding" not in raw:
        raise BindingValidationError(
            f"Binding file '{path}' must contain a top-level 'binding:' key"
        )
    body = raw["binding"]
    if not isinstance(body, dict):
        raise BindingValidationError(f"Binding file '{path}': 'binding' block must be a mapping")
    declared_pipeline = body.get("pipeline")
    if not isinstance(declared_pipeline, str) or not declared_pipeline.strip():
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.pipeline' must be a non-empty string"
        )
    # A binding file's own 'pipeline:' field always names the bare pipeline
    # id -- the file already lives inside its resolving pack's own namespace,
    # so it carries no need to restate the pack qualifier a caller's
    # `pipeline_id` argument may add.
    if declared_pipeline.strip() != bare_pipeline_id:
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.pipeline' is "
            f"'{declared_pipeline}' but the file path declares pipeline "
            f"'{bare_pipeline_id}'"
        )
    declared_profile = body.get("profile")
    if not isinstance(declared_profile, str) or not declared_profile.strip():
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.profile' must be a non-empty string"
        )
    if declared_profile.strip() != profile:
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.profile' is "
            f"'{declared_profile}' but the file name declares profile "
            f"'{profile}'"
        )
    # REQ-PIPELINE-069 AC-001/AC-002: 'ai_tool' is no longer unconditionally
    # required. A binding that omits it entirely inherits the value from the
    # pipeline's owning pack manifest (or is refused, for a pipeline outside
    # any pack) -- resolved by the caller, which has that context. Here only
    # the shape is checked: a declared 'ai_tool' must still be a non-empty
    # string, distinct from a key that is simply absent.
    ai_tool_raw = body.get("ai_tool")
    if ai_tool_raw is not None and (not isinstance(ai_tool_raw, str) or not ai_tool_raw.strip()):
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.ai_tool' must be a non-empty string when present"
        )
    ai_tool = ai_tool_raw.strip() if isinstance(ai_tool_raw, str) else None
    resolve_raw = body.get("resolve")
    if resolve_raw is None:
        resolve_raw = {}
    if not isinstance(resolve_raw, dict):
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.resolve' must be a mapping "
            f"of contract-name to '<pack>:<workflow>'"
        )
    resolve: dict[str, str] = {}
    for k, v in resolve_raw.items():
        if not isinstance(k, str) or not k.strip():
            raise BindingValidationError(
                f"Binding file '{path}': 'binding.resolve' keys must be "
                f"non-empty strings; got {k!r}"
            )
        if not isinstance(v, str) or not v.strip():
            raise BindingValidationError(
                f"Binding file '{path}': 'binding.resolve.{k}' must be a "
                f"non-empty '<pack>:<workflow>' string; got {v!r}"
            )
        resolve[k.strip()] = v.strip()
    streaming_declared = "streaming" in body
    streaming_raw = body.get("streaming", False)
    if not isinstance(streaming_raw, bool):
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.streaming' must be a boolean "
            f"(true/false); got {streaming_raw!r}"
        )
    thinking_declared = "thinking_budget_tokens" in body
    thinking_raw = body.get("thinking_budget_tokens", 0)
    # bool is a subclass of int; reject it explicitly so a stray `true` is a
    # clear error rather than a silent budget of 1.
    if isinstance(thinking_raw, bool) or not isinstance(thinking_raw, int):
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.thinking_budget_tokens' must be a "
            f"non-negative integer; got {thinking_raw!r}"
        )
    if thinking_raw < 0:
        raise BindingValidationError(
            f"Binding file '{path}': 'binding.thinking_budget_tokens' must be a "
            f"non-negative integer; got {thinking_raw!r}"
        )
    return Binding(
        pipeline=pipeline_id,
        profile=profile,
        ai_tool=ai_tool,
        resolve=resolve,
        streaming=streaming_raw,
        thinking_budget_tokens=thinking_raw,
        streaming_declared=streaming_declared,
        thinking_budget_declared=thinking_declared,
    )


def load_contract(
    workspace_root: Path, contract_name: str, own_pack: str | None = None
) -> Contract:
    """Load and parse a contract JSON file from the workspace.

    Args:
        workspace_root: Root of the target workspace.
        contract_name: Contract name (no extension), optionally pack-qualified
            (``<pack>:<name>``).
        own_pack: The pack a bare ``contract_name`` resolves against. ``None``
            when the pipeline lives outside any pack.

    Returns:
        Parsed :class:`Contract`.

    Raises:
        BindingValidationError: If the file is absent, unreadable, or malformed.
    """
    path = contract_file_path(workspace_root, contract_name, own_pack)
    qualified = _split_qualified_name(contract_name)
    resolving_pack, bare_name = qualified if qualified is not None else (own_pack, contract_name)
    if not path.exists():
        raise BindingValidationError(
            f"Contract file missing for contract '{contract_name}': "
            + describe_missing_artifact(_CONTRACTS_DIRECTORY, f"{bare_name}.json", resolving_pack)
        )
    try:
        with path.open() as f:
            raw = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise BindingValidationError(f"Contract file '{path}' could not be read: {exc}") from exc
    if not isinstance(raw, dict):
        raise BindingValidationError(f"Contract file '{path}': top-level value must be an object")
    name = raw.get("name", bare_name)
    if not isinstance(name, str) or not name.strip():
        raise BindingValidationError(f"Contract file '{path}': 'name' must be a non-empty string")
    tools_raw = raw.get("tools") or []
    if not isinstance(tools_raw, list):
        raise BindingValidationError(f"Contract file '{path}': 'tools' must be a list of strings")
    tools: list[str] = []
    for entry in tools_raw:
        if not isinstance(entry, str) or not entry.strip():
            raise BindingValidationError(
                f"Contract file '{path}': 'tools' entries must be non-empty strings; got {entry!r}"
            )
        tools.append(entry.strip())
    try:
        output_schema = parse_output_schema(raw.get("output"), f"contract '{name.strip()}'")
    except OutputSchemaError as exc:
        raise BindingValidationError(
            f"Contract file '{path}': invalid output schema -- {exc}"
        ) from exc
    input_name, input_schema = _parse_contract_input(raw.get("input"), name.strip(), path)
    return Contract(
        name=name.strip(),
        input=input_name,
        input_schema=input_schema,
        output=output_schema,
        description=(raw.get("description") if isinstance(raw.get("description"), str) else None),
        tools=tools,
    )


def _parse_contract_input(
    raw_input: object, contract_name: str, path: Path
) -> tuple[str | None, dict[str, OutputField]]:
    """Parse a contract's ``input`` declaration into (bare name, typed schema).

    REQ-PIPELINE-053 AC-001: the legacy bare-string form (``"input": "text"``)
    remains accepted and is treated as untyped -- it parses to
    ``(name, {})``. A typed form (a mapping of ``key -> {type, values?,
    required?}``, mirroring the output field shape) is parsed by the same
    schema machinery as :func:`parse_output_schema` and returns
    ``(None, schema)``. Absent (``None``) parses to ``(None, {})``, exactly
    like an absent ``output`` block. Any other shape -- a number, list,
    bool, or other malformed value -- is rejected the same way
    :func:`parse_output_schema` rejects a malformed ``output`` block, rather
    than being silently treated as "no input declared".

    Args:
        raw_input: The raw ``input`` field value from the contract JSON.
        contract_name: The contract's own name, for schema-error context.
        path: The contract file path, for the wrapping error message.

    Returns:
        ``(input_name, input_schema)`` -- exactly one is non-empty/non-None.

    Raises:
        BindingValidationError: When a mapping form fails schema parsing, or
            ``raw_input`` is present but neither a string nor a mapping.
    """
    if raw_input is None:
        return (None, {})
    if isinstance(raw_input, str):
        return (raw_input, {})
    if isinstance(raw_input, dict):
        try:
            return (
                None,
                parse_output_schema(raw_input, f"contract '{contract_name}' input"),
            )
        except OutputSchemaError as exc:
            raise BindingValidationError(
                f"Contract file '{path}': invalid input schema -- {exc}"
            ) from exc
    raise BindingValidationError(
        f"Contract file '{path}': 'input' must be a string or a mapping of "
        f"key -> {{type, values?, required?}}; got {type(raw_input).__name__}"
    )


def parse_pack_workflow(reference: str) -> tuple[str, str]:
    """Split a ``<pack>:<workflow>`` binding value.

    Args:
        reference: The string value from a binding's ``resolve`` map.

    Returns:
        ``(pack, workflow)``.

    Raises:
        BindingValidationError: When the value is not in ``<pack>:<workflow>``
            form.
    """
    if ":" not in reference:
        raise BindingValidationError(
            f"Binding resolve value '{reference}' must be in '<pack>:<workflow>' form"
        )
    parts = reference.split(":")
    if len(parts) != 2 or not parts[0].strip() or not parts[1].strip():
        raise BindingValidationError(
            f"Binding resolve value '{reference}' is malformed; expected '<pack>:<workflow>'"
        )
    return parts[0].strip(), parts[1].strip()


def mock_workflow_path(
    workspace_root: Path, workflow_name: str, own_pack: str | None = None
) -> Path | None:
    """Return the mock workflow that answers *workflow_name*, or ``None``.

    ``workflow_name`` may be pack-qualified (``<pack>:<name>``); a bare name
    resolves against ``own_pack`` -- the pipeline's own pack -- when one is
    given (REQ-PLATFORM-046). Layered like every other pack-scoped artifact:
    the flat workspace override wins, then the resolving pack's own
    ``mock-workflows/`` directory.
    """
    return _resolve_pack_scoped_artifact(
        workspace_root,
        _MOCK_WORKFLOWS_DIRECTORY,
        workflow_name,
        own_pack,
        lambda bare: f"{bare}.yaml",
    )


def mock_workflow_exists(
    workspace_root: Path, workflow_name: str, own_pack: str | None = None
) -> bool:
    """Return True when a mock workflow named ``workflow_name`` resolves.

    Used by binding validation to confirm a mock binding resolves to a real
    file before pipeline execution begins.
    """
    return mock_workflow_path(workspace_root, workflow_name, own_pack) is not None
