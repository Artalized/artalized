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

"""Pack-declared client-facing capabilities: the declaration model and its parser.

A pack exposes its own server-side business logic to clients by declaring named
*capabilities* in a `capabilities.json` at the pack root. Each declaration names
the pack-provided handler that serves it, so the platform contributes transport
and governance while the pack contributes the logic. Adding a capability is a
pack-source change; it requires no engine or server code change.

The declaration lives in its own file rather than inside `manifest.json` because
the manifest is projected onto the public pack-listing wire shape: folding a
capability block into it would either leak into every `list_installed_packs`
response or force that projection to start stripping keys. A sibling file also
matches how `contracts/`, `bindings/` and `scripts/` are already separate pack
source concerns.

Two capability kinds exist:

- ``query`` -- request/response. One handler invocation produces one result.
- ``subscribe`` -- a live feed. The handler produces an initial snapshot, and the
  capability's declared watch condition drives subsequent invocations.

Parsing collects every problem and raises once, so a pack author sees the whole
list in a single install attempt rather than one error per round-trip. The gate
runs at install/registration time: a malformed declaration, or one naming a
handler the pack does not ship, is refused before deployment writes anything and
therefore before any client could invoke it.

This module is deliberately dependency-free (stdlib only) and is mirrored
byte-for-byte between `pipeline/artalized_pipeline/pack_capabilities.py` and
`server/artalized_server/pack_capabilities.py`. The mirror exists because the
server and the pipeline engine are independent packages that integrate only
through the CLI/subprocess contract, not by importing each other's code: the
engine validates a declaration at install and invokes its handler, while the
server reads the same declaration to route a client request. A test in each
package asserts the two copies are identical, so drift fails the build instead of
surfacing later as a behavioural divergence between the two halves.
"""

import json
import os
import re
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from .config_root import config_root
from .pack_resolution import authored_pack_root, resolve_pack_root

# Pack-root-relative name of the declaration file, identical in a pack's source
# tree and in its authored `.artalized/packs/<pack>/` or fetched
# `.artalized/packs-fetched/<pack>/` namespace.
CAPABILITIES_FILENAME = "capabilities.json"

# Binding profile an agent-backed capability resolves under. An agent handler
# names a contract, and a contract is wired to a concrete workflow by a binding
# -- the existing per-pipeline binding tier, keyed here by the capability name
# instead of a pipeline id. Reusing that tier verbatim is what keeps an
# agent-backed capability free of any new deployment concept, including its
# optionality: a pack that ships no binding under this profile resolves the
# contract implicitly to `<own pack>:<contract>`.
DEFAULT_CAPABILITY_BINDING_PROFILE = "default"

# A capability name addresses the capability on the wire and is never a path
# segment, but it is echoed into error messages and audit rows, so it is held to
# a conservative identifier shape rather than accepted as arbitrary text.
_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

# Keys a declaration entry may carry. An unknown key is rejected rather than
# ignored: silently dropping a misspelled `hanlder` would leave the capability
# unusable with no diagnostic at the only point an author is looking.
_CAPABILITY_KEYS = frozenset({"name", "kind", "description", "handler", "watch"})
_HANDLER_KEYS = frozenset({"type", "path", "contract"})
_WATCH_KEYS = frozenset({"type", "path"})


class CapabilityDeclarationError(Exception):
    """Raised when a pack's capability declarations are malformed or dangling.

    Carries every collected problem so one install attempt reports the whole
    list. ``errors`` holds the individual messages; ``str(exc)`` renders them as
    an indented block in the engine's established validation-report shape.
    """

    def __init__(self, pack_name: str, errors: list[str]) -> None:
        self.pack_name = pack_name
        self.errors = list(errors)
        joined = "\n".join(f"  - {error}" for error in self.errors)
        super().__init__(f"Pack '{pack_name}' has invalid capability declarations:\n{joined}")


class PackManifestError(Exception):
    """Raised when a pack's `manifest.json` exists but cannot be interpreted.

    Distinct from "the manifest declares no `ai_tool`", which is an ordinary
    absence the caller reports as its own operator-facing advice. Collapsing the
    two would tell an operator with a truncated or unreadable manifest to add a
    key that is visibly already there.
    """


class CapabilityKind(str, Enum):
    """How a client invokes a capability.

    Inheriting from ``str`` lets a member serialize directly to its wire value,
    matching the platform's other wire enums.
    """

    QUERY = "query"
    SUBSCRIBE = "subscribe"


class HandlerType(str, Enum):
    """The pack-provided executable that serves a capability."""

    SCRIPT = "script"
    AGENT = "agent"


class WatchType(str, Enum):
    """The change a ``subscribe`` capability refreshes on.

    Deliberately a separate vocabulary from the pipeline watch *node* condition
    types in ``models.py``, even though two names coincide. A watch node triggers
    a pipeline run and carries run-lane and concurrency semantics; a capability
    watch only refreshes a live subscription. Sharing one enum would couple two
    unrelated lifecycles, so the names are kept consistent for a pack author
    while the vocabularies stay independent.

    - ``fs.change`` -- any file matching a workspace-relative glob changed.
    - ``git.refs`` -- the workspace's git refs changed. Distinct from an
      ``fs.change`` glob over ``.git/refs`` because git stores refs loose *or*
      packed, so a glob over the loose directory alone misses a packed update.
    """

    FS_CHANGE = "fs.change"
    GIT_REFS = "git.refs"


@dataclass(frozen=True)
class CapabilityHandler:
    """The pack-provided handler that serves a capability.

    Exactly one of the two payload fields is populated, selected by ``type``:
    ``path`` for a ``script`` handler (pack-root-relative), ``contract`` for an
    ``agent`` handler (the contract name the pack ships and its binding
    resolves).
    """

    type: HandlerType
    path: str | None = None
    contract: str | None = None


@dataclass(frozen=True)
class CapabilityWatch:
    """The change condition that drives a ``subscribe`` capability's updates.

    ``path`` is a workspace-relative glob and is required by -- and only
    meaningful for -- ``fs.change``.
    """

    type: WatchType
    path: str | None = None


@dataclass(frozen=True)
class PackCapability:
    """One named client-facing capability a pack declares."""

    name: str
    kind: CapabilityKind
    handler: CapabilityHandler
    description: str = ""
    watch: CapabilityWatch | None = None

    def to_dict(self) -> dict:
        """Project onto the wire shape clients and the server exchange."""
        entry: dict = {
            "name": self.name,
            "kind": self.kind.value,
            "handler_type": self.handler.type.value,
        }
        if self.description:
            entry["description"] = self.description
        if self.watch is not None:
            entry["watch_type"] = self.watch.type.value
        return entry


def _is_contained_relative_path(value: str) -> bool:
    """Return whether *value* is a relative path that cannot escape its root.

    Rejects absolute paths and any ``..`` segment, so a declared handler or watch
    glob can only ever name something inside the pack or workspace it belongs to.
    """
    if not value or value.startswith("/") or value.startswith("\\"):
        return False
    parts = re.split(r"[\\/]+", value)
    return ".." not in parts


def _parse_enum(raw: object, enum_type: type, label: str, errors: list[str]):
    """Parse *raw* into *enum_type*, appending a diagnostic and returning None on failure."""
    valid = ", ".join(member.value for member in enum_type)
    if not isinstance(raw, str) or not raw:
        errors.append(f"{label} is required and must be one of: {valid}")
        return None
    try:
        return enum_type(raw)
    except ValueError:
        errors.append(f"{label} {raw!r} is not recognised; valid values: {valid}")
        return None


def _parse_handler(raw: object, label: str, errors: list[str]) -> CapabilityHandler | None:
    """Parse the ``handler`` block of one declaration entry."""
    if not isinstance(raw, dict):
        errors.append(f"{label}: 'handler' is required and must be an object")
        return None
    unknown = sorted(set(raw) - _HANDLER_KEYS)
    if unknown:
        errors.append(f"{label}: handler has unknown key(s): {', '.join(unknown)}")
        return None
    handler_type = _parse_enum(raw.get("type"), HandlerType, f"{label}: handler 'type'", errors)
    if handler_type is None:
        return None
    if handler_type is HandlerType.SCRIPT:
        path = raw.get("path")
        if not isinstance(path, str) or not path:
            errors.append(f"{label}: a script handler requires a non-empty 'path'")
            return None
        if not _is_contained_relative_path(path):
            errors.append(
                f"{label}: handler path {path!r} must be relative to the pack root "
                "and must not contain '..'"
            )
            return None
        if raw.get("contract") is not None:
            errors.append(f"{label}: a script handler must not declare 'contract'")
            return None
        return CapabilityHandler(type=handler_type, path=path)
    contract = raw.get("contract")
    if not isinstance(contract, str) or not contract:
        errors.append(f"{label}: an agent handler requires a non-empty 'contract'")
        return None
    if not _NAME_PATTERN.match(contract):
        errors.append(f"{label}: handler contract {contract!r} is not a valid contract name")
        return None
    if raw.get("path") is not None:
        errors.append(f"{label}: an agent handler must not declare 'path'")
        return None
    return CapabilityHandler(type=handler_type, contract=contract)


def _parse_watch(raw: object, label: str, errors: list[str]) -> CapabilityWatch | None:
    """Parse the ``watch`` block of one declaration entry."""
    if not isinstance(raw, dict):
        errors.append(f"{label}: 'watch' must be an object")
        return None
    unknown = sorted(set(raw) - _WATCH_KEYS)
    if unknown:
        errors.append(f"{label}: watch has unknown key(s): {', '.join(unknown)}")
        return None
    watch_type = _parse_enum(raw.get("type"), WatchType, f"{label}: watch 'type'", errors)
    if watch_type is None:
        return None
    path = raw.get("path")
    if watch_type is WatchType.FS_CHANGE:
        if not isinstance(path, str) or not path:
            errors.append(f"{label}: an 'fs.change' watch requires a non-empty 'path' glob")
            return None
        if not _is_contained_relative_path(path):
            errors.append(
                f"{label}: watch path {path!r} must be relative to the workspace root "
                "and must not contain '..'"
            )
            return None
        return CapabilityWatch(type=watch_type, path=path)
    if path is not None:
        errors.append(f"{label}: a {watch_type.value!r} watch must not declare 'path'")
        return None
    return CapabilityWatch(type=watch_type)


def _parse_capability(raw: object, index: int, errors: list[str]) -> PackCapability | None:
    """Parse one entry of the ``capabilities`` array."""
    label = f"capability[{index}]"
    if not isinstance(raw, dict):
        errors.append(f"{label} must be an object")
        return None
    name = raw.get("name")
    if isinstance(name, str) and name:
        label = f"capability {name!r}"
    unknown = sorted(set(raw) - _CAPABILITY_KEYS)
    if unknown:
        errors.append(f"{label} has unknown key(s): {', '.join(unknown)}")
        return None
    if not isinstance(name, str) or not name:
        errors.append(f"{label}: 'name' is required and must be a non-empty string")
        return None
    if not _NAME_PATTERN.match(name):
        errors.append(
            f"{label}: name must start with a letter or digit and contain only "
            "letters, digits, '.', '_' or '-'"
        )
        return None
    description = raw.get("description", "")
    if not isinstance(description, str):
        errors.append(f"{label}: 'description' must be a string")
        return None
    kind = _parse_enum(raw.get("kind"), CapabilityKind, f"{label}: 'kind'", errors)
    if kind is None:
        return None
    handler = _parse_handler(raw.get("handler"), label, errors)
    if handler is None:
        return None
    watch_raw = raw.get("watch")
    if kind is CapabilityKind.SUBSCRIBE:
        if watch_raw is None:
            errors.append(
                f"{label}: a 'subscribe' capability requires a 'watch' condition that "
                "drives its updates"
            )
            return None
        watch = _parse_watch(watch_raw, label, errors)
        if watch is None:
            return None
    else:
        if watch_raw is not None:
            errors.append(
                f"{label}: a 'query' capability must not declare 'watch'; only a "
                "'subscribe' capability is watch-driven"
            )
            return None
        watch = None
    return PackCapability(
        name=name, kind=kind, handler=handler, description=description, watch=watch
    )


def parse_capabilities_document(document: object, pack_name: str) -> list[PackCapability]:
    """Parse a `capabilities.json` document into declarations.

    Every structural problem is collected and reported together, so one install
    attempt tells a pack author the whole list.

    Args:
        document: The parsed JSON document.
        pack_name: Pack the document belongs to, used in the error message.

    Returns:
        The declared capabilities, in document order.

    Raises:
        CapabilityDeclarationError: When any declaration is malformed.
    """
    errors: list[str] = []
    if not isinstance(document, dict):
        raise CapabilityDeclarationError(
            pack_name, [f"{CAPABILITIES_FILENAME} must contain a JSON object"]
        )
    unknown = sorted(set(document) - {"capabilities"})
    if unknown:
        errors.append(f"{CAPABILITIES_FILENAME} has unknown top-level key(s): {', '.join(unknown)}")
    raw_entries = document.get("capabilities")
    if not isinstance(raw_entries, list):
        errors.append("'capabilities' is required and must be an array")
        raise CapabilityDeclarationError(pack_name, errors)
    capabilities: list[PackCapability] = []
    seen: set[str] = set()
    for index, raw in enumerate(raw_entries):
        capability = _parse_capability(raw, index, errors)
        if capability is None:
            continue
        if capability.name in seen:
            errors.append(f"capability {capability.name!r} is declared more than once")
            continue
        seen.add(capability.name)
        capabilities.append(capability)
    if errors:
        raise CapabilityDeclarationError(pack_name, errors)
    return capabilities


def read_capabilities_file(pack_root: Path, pack_name: str) -> list[PackCapability]:
    """Read and parse a pack's declarations from *pack_root*.

    A pack that declares no capabilities simply ships no file; that is the common
    case and yields an empty list. A file that exists but cannot be read or
    parsed is an error, never a silent skip -- the whole point of the declaration
    is that a client can rely on it.

    Args:
        pack_root: The pack's source directory, or its authored or fetched
            workspace namespace. The filename is the same in all three.
        pack_name: Pack the file belongs to, used in the error message.

    Returns:
        The declared capabilities, empty when the pack declares none.

    Raises:
        CapabilityDeclarationError: When the file is unreadable or malformed.
    """
    path = pack_root / CAPABILITIES_FILENAME
    if not path.exists():
        return []
    try:
        with path.open() as f:
            document = json.load(f)
    except json.JSONDecodeError as exc:
        raise CapabilityDeclarationError(
            pack_name, [f"{CAPABILITIES_FILENAME} is not valid JSON: {exc}"]
        ) from exc
    except OSError as exc:
        raise CapabilityDeclarationError(
            pack_name, [f"{CAPABILITIES_FILENAME} could not be read: {exc}"]
        ) from exc
    return parse_capabilities_document(document, pack_name)


def resolve_handler_script(pack_root: Path, capability: PackCapability) -> Path | None:
    """Return the script a ``script`` handler names, or None when it is absent.

    The path is pack-root-relative and identical in a pack's source tree and its
    deployed namespace, because `scripts/` deploys verbatim. Returns ``None`` for
    an agent handler, whose executable is not a file in the pack.
    """
    if capability.handler.type is not HandlerType.SCRIPT or not capability.handler.path:
        return None
    candidate = pack_root / capability.handler.path
    return candidate if candidate.is_file() else None


def resolve_handler_contract(pack_root: Path, capability: PackCapability) -> Path | None:
    """Return the contract file an ``agent`` handler names, or None when absent.

    Two locations are checked because the source and deployed layouts differ: a
    pack ships `contracts/<name>.json`, and deployment rewrites that to
    `nodes/<name>/contract.json` inside the pack namespace. Checking both lets
    one validator serve the install-time gate and the serve-time lookup.
    """
    if capability.handler.type is not HandlerType.AGENT or not capability.handler.contract:
        return None
    contract = capability.handler.contract
    for candidate in (
        pack_root / "contracts" / f"{contract}.json",
        pack_root / "nodes" / contract / "contract.json",
    ):
        if candidate.is_file():
            return candidate
    return None


def _capability_binding_dirs(pack_root: Path, workspace_root: Path | None) -> tuple[Path, ...]:
    """Return the directories a capability binding can live in, workspace first.

    A pack ships the file in its own `bindings/`, and a workspace can override it
    with a same-named file in the workspace-global `.artalized/bindings/` beside
    every pipeline binding. The workspace layer is listed first because that is
    the layering rule everywhere else: a workspace file wins over the file the
    pack provides.

    The workspace directory is passed in rather than derived from `pack_root`.
    Deriving it held only for an authored or fetched pack, whose root sits at
    `<ws>/.artalized/packs/<pack>` or `<ws>/.artalized/packs-fetched/<pack>`;
    for a pack resolved from the platform the derivation walked into the
    platform tree and the workspace override was never seen at all. `None`
    means there is no workspace in play -- the install gate reading a staged
    pack source -- and only the pack's own layer applies.
    """
    shipped = (pack_root / "bindings",)
    if workspace_root is None:
        return shipped
    return (config_root(workspace_root) / "bindings", *shipped)


def list_capability_binding_profiles(
    pack_root: Path, capability: PackCapability, workspace_root: Path | None = None
) -> list[str]:
    """Return every binding profile the pack ships for *capability*, sorted.

    This is the single enumeration both the install gate and invocation ask, so
    "ships a binding" cannot mean one thing at install and another at first
    call. Scanning for `<capability>.<profile>.binding.yaml` rather than probing
    the default filename is what lets a pack shipping only a non-default profile
    be seen -- and refused -- at install instead of registering and then failing
    every invocation.
    """
    if capability.handler.type is not HandlerType.AGENT:
        return []
    prefix = f"{capability.name}."
    suffix = ".binding.yaml"
    profiles: set[str] = set()
    for directory in _capability_binding_dirs(pack_root, workspace_root):
        if not directory.is_dir():
            continue
        for entry in directory.iterdir():
            if not entry.is_file():
                continue
            name = entry.name
            if not name.startswith(prefix) or not name.endswith(suffix):
                continue
            profile = name[len(prefix) : -len(suffix)]
            if profile:
                profiles.add(profile)
    return sorted(profiles)


def resolve_handler_binding(
    pack_root: Path,
    capability: PackCapability,
    profile: str = DEFAULT_CAPABILITY_BINDING_PROFILE,
    workspace_root: Path | None = None,
) -> Path | None:
    """Return the binding file an ``agent`` handler resolves through, or None.

    An agent handler names a contract, which a binding wires to a concrete
    workflow and an AI tool. The pack ships that binding as
    `bindings/<capability>.<profile>.binding.yaml`, keyed by the capability name
    where a pipeline binding is keyed by a pipeline id -- the same tier, no new
    concept. A workspace file of the same name in `.artalized/bindings/`
    overrides it, so both layers are checked, workspace first.

    Shipping that file is optional: a pack that does not ship it resolves the
    handler contract implicitly, exactly as a pack pipeline does. `None` means
    "no explicit binding", not "misconfigured" -- see
    :func:`implicit_handler_reference`.
    """
    if capability.handler.type is not HandlerType.AGENT:
        return None
    filename = f"{capability.name}.{profile}.binding.yaml"
    for directory in _capability_binding_dirs(pack_root, workspace_root):
        candidate = directory / filename
        if candidate.is_file():
            return candidate
    return None


def implicit_handler_reference(pack_name: str, capability: PackCapability) -> str | None:
    """Return the `<pack>:<workflow>` an agent handler resolves to with no binding.

    A pack whose capability binding would be the identity ships no binding file
    at all, and its handler contract resolves to `<own pack>:<contract name>`.
    This is the same rule pipeline startup applies to an unbound contract, so a
    pack author learns one rule for `<pack>:<contract>` resolution rather than
    two opposite ones.
    """
    if capability.handler.type is not HandlerType.AGENT or not capability.handler.contract:
        return None
    return f"{pack_name}:{capability.handler.contract}"


def pack_manifest_ai_tool(pack_root: Path) -> str | None:
    """Return the non-empty `ai_tool` a pack declares in its manifest, or None.

    A capability resolving implicitly has no binding file to name the
    executable, so the pack declares one for all of its implicit resolutions in
    `manifest.json` -- the same pack-level declaration pipeline startup reads.

    A manifest that exists but cannot be interpreted is a different operator
    problem from one that simply declares no tool -- a truncated copy or a wrong
    file mode must not be reported as a missing key the operator can see is
    present -- so those cases raise with the underlying cause instead of
    collapsing into `None`.

    Args:
        pack_root: The pack directory whose manifest is read.

    Returns:
        The declared tool, or `None` when the manifest is absent or declares no
        non-empty `ai_tool`.

    Raises:
        PackManifestError: When the manifest exists but cannot be read, is not
            valid JSON, or is not a JSON object.
    """
    manifest_path = pack_root / "manifest.json"
    if not manifest_path.is_file():
        return None
    try:
        manifest = json.loads(manifest_path.read_text())
    except OSError as exc:
        raise PackManifestError(f"{manifest_path} cannot be read: {exc}") from exc
    except ValueError as exc:
        raise PackManifestError(f"{manifest_path} is not valid JSON: {exc}") from exc
    if not isinstance(manifest, dict):
        raise PackManifestError(
            f"{manifest_path} must contain a JSON object, got {type(manifest).__name__}"
        )
    declared = manifest.get("ai_tool")
    if not isinstance(declared, str) or not declared.strip():
        return None
    return declared.strip()


def implicit_resolution_error(
    pack_root: Path, pack_name: str, capability: PackCapability
) -> str | None:
    """Return why an implicitly resolving agent handler is unusable, or None.

    A pack shipping no binding for the capability resolves its contract to
    `<own pack>:<contract>` and takes its executable from `manifest.json`, which
    is legal. The only failures left are a manifest that declares no tool and a
    manifest that cannot be interpreted at all, reported apart so an operator
    with a truncated manifest is never told to add a key that is visibly already
    there.
    """
    prefix = (
        f"ships no bindings/{capability.name}."
        f"{DEFAULT_CAPABILITY_BINDING_PROFILE}.binding.yaml, so it resolves contract "
        f"{capability.handler.contract!r} implicitly to "
        f"{implicit_handler_reference(pack_name, capability)!r}, whose AI tool "
        f"comes from the pack manifest, but "
    )
    try:
        declared = pack_manifest_ai_tool(pack_root)
    except PackManifestError as exc:
        return f"{prefix}{exc}"
    if declared is None:
        return (
            f"{prefix}manifest.json of pack '{pack_name}' declares no non-empty "
            f"'ai_tool'; declare one, or ship the binding"
        )
    return None


def resolve_handler_workflow(
    pack_name: str, capability: PackCapability, resolve: dict[str, str] | None
) -> str | None:
    """Return the `<pack>:<workflow>` an agent handler's contract resolves to.

    One rule, stated once: an explicit `resolve` entry wins, and a contract with
    no entry -- because the pack ships no binding at all, or because the loaded
    binding is simply silent about that contract -- resolves to
    `<own pack>:<contract>`. This mirrors the pipeline-side rule verbatim, so a
    binding that carries only `ai_tool`/`streaming`/`thinking_budget_tokens`
    never has to spell out an identity mapping for the capability's contract.

    Args:
        pack_name: Pack owning the capability, the namespace of the implicit
            reference.
        capability: The declaration whose handler contract is resolved.
        resolve: The loaded binding's `resolve` map, or ``None`` when no binding
            applies.

    Returns:
        The resolved reference, or ``None`` when the handler names no contract
        to resolve.
    """
    contract = capability.handler.contract
    if not contract:
        return None
    explicit = resolve.get(contract) if resolve else None
    return explicit or implicit_handler_reference(pack_name, capability)


@dataclass(frozen=True)
class CapabilityBindingResolution:
    """How an agent handler reaches a workflow, decided once for all callers.

    Exactly one of the three fields is meaningful: ``error`` names a pack that
    cannot be served at all, ``binding_path`` names the binding file that
    governs the resolution, and neither being set means the capability resolves
    implicitly from the pack manifest. The install gate and the invocation path
    both branch on this one value, which is what stops an install-accepts /
    invoke-refuses divergence from reappearing: there is no second probe left to
    disagree with the first.
    """

    profile: str
    shipped_profiles: list[str]
    binding_path: Path | None = None
    ai_tool: str | None = None
    error: str | None = None

    @property
    def implicit(self) -> bool:
        """Whether the contract resolves to `<own pack>:<contract>`."""
        return self.error is None and self.binding_path is None


def resolve_capability_binding(
    pack_root: Path,
    pack_name: str,
    capability: PackCapability,
    profile: str = DEFAULT_CAPABILITY_BINDING_PROFILE,
    workspace_root: Path | None = None,
) -> CapabilityBindingResolution:
    """Decide how *capability*'s agent handler reaches a workflow under *profile*.

    The whole rule lives here:

    - The pack ships no profile for the capability: the contract resolves
      implicitly and the pack manifest must name the executable.
    - The pack ships the requested profile: that binding governs, and it always
      resolves -- an entry for the contract wins, an absent entry falls back to
      the implicit reference (:func:`resolve_handler_workflow`), so a shipped
      binding can never turn into an invocation-time refusal.
    - The pack ships profiles but not the requested one: refused, naming what it
      does ship. This is the AC-003 distinction, applied at install rather than
      deferred to the first client call.

    Args:
        pack_root: The pack's source directory or deployed namespace.
        pack_name: Pack owning the capability.
        capability: The declaration being resolved.
        profile: Binding profile the invocation would take.
        workspace_root: Workspace whose `.artalized/bindings/` may override what
            the pack ships. ``None`` for the install gate, which reads a staged
            pack source with no workspace behind it.

    Returns:
        The resolution; ``error`` is set when the capability cannot be served.
    """
    shipped = list_capability_binding_profiles(pack_root, capability, workspace_root)
    if profile in shipped:
        return CapabilityBindingResolution(
            profile=profile,
            shipped_profiles=shipped,
            binding_path=resolve_handler_binding(pack_root, capability, profile, workspace_root),
        )
    if shipped:
        return CapabilityBindingResolution(
            profile=profile,
            shipped_profiles=shipped,
            error=(
                f"does not ship binding profile {profile!r}; it ships {shipped}. "
                f"A capability that ships no binding profile at all resolves its "
                f"contract implicitly to "
                f"{implicit_handler_reference(pack_name, capability)!r}, but one "
                f"that ships profiles must ship the requested one -- ship "
                f"bindings/{capability.name}.{profile}.binding.yaml, or ship none "
                f"for the capability at all"
            ),
        )
    reason = implicit_resolution_error(pack_root, pack_name, capability)
    return CapabilityBindingResolution(
        profile=profile,
        shipped_profiles=shipped,
        # Reading the manifest only once the implicit path is known usable keeps
        # the unreadable-manifest case reported by `reason`, never raised here.
        ai_tool=None if reason else pack_manifest_ai_tool(pack_root),
        error=reason,
    )


def validate_pack_capabilities(pack_root: Path, pack_name: str) -> list[PackCapability]:
    """Parse *and* dereference a pack's declarations, refusing a dangling handler.

    This is the fail-fast install gate. Parsing alone accepts a declaration that
    names a handler the pack does not ship; that capability would register
    successfully and fail only when a client first invoked it. Dereferencing the
    handler here moves the failure to install time, where the operator installing
    the pack can act on it.

    Every condition a handler needs in order to be *invocable* is checked, not
    merely that a file exists: a script handler must also be executable, and an
    agent handler must ship the contract it names plus a way to reach a workflow
    and an AI tool -- either an explicit binding, or the implicit resolution to
    `<own pack>:<contract>` backed by the manifest's `ai_tool`. A declaration
    that survives this gate can be served.

    The binding half of that check is delegated to
    :func:`resolve_capability_binding` -- the same call the invocation path
    makes -- so the gate and the invocation cannot hold different notions of
    what a pack ships: whatever this accepts, invocation resolves.

    Args:
        pack_root: The pack directory whose handlers must resolve.
        pack_name: Pack being validated, used in the error message.

    Returns:
        The validated capabilities, empty when the pack declares none.

    Raises:
        CapabilityDeclarationError: When a declaration is malformed or its
            handler does not resolve inside the pack.
    """
    capabilities = read_capabilities_file(pack_root, pack_name)
    errors: list[str] = []
    for capability in capabilities:
        handler = capability.handler
        label = f"capability {capability.name!r}"
        if handler.type is HandlerType.SCRIPT:
            script = resolve_handler_script(pack_root, capability)
            if script is None:
                errors.append(
                    f"{label}: handler script {handler.path!r} does not exist in pack '{pack_name}'"
                )
            elif not os.access(script, os.X_OK):
                errors.append(
                    f"{label}: handler script {handler.path!r} is not executable; "
                    "a capability handler is spawned directly and needs its "
                    "executable bit and an interpreter shebang"
                )
            continue
        if resolve_handler_contract(pack_root, capability) is None:
            errors.append(
                f"{label}: handler contract {handler.contract!r} is not shipped by "
                f"pack '{pack_name}'"
            )
        resolution = resolve_capability_binding(pack_root, pack_name, capability)
        if resolution.error is not None:
            errors.append(f"{label}: {resolution.error}")
    if errors:
        raise CapabilityDeclarationError(pack_name, errors)
    return capabilities


def deployed_pack_root(workspace_root: Path, pack_name: str) -> Path:
    """Return the directory *pack_name* resolves to for *workspace_root*.

    The pack's authored or fetched namespace when the workspace holds it, and
    the platform pack source when it is a first-party pack -- which is never
    installed, so a workspace-only lookup would find nothing and silently
    report a pack that ships capabilities as declaring none. When the name
    resolves nowhere, the authored-layer path is returned as the default
    location a workspace-owned pack takes.
    """
    resolved = resolve_pack_root(workspace_root, pack_name)
    if resolved is not None:
        return resolved
    return authored_pack_root(workspace_root, pack_name)


def load_pack_capabilities(workspace_root: Path, pack_name: str) -> list[PackCapability]:
    """Read a pack's declarations from the layer that resolves it in a workspace.

    Raises:
        CapabilityDeclarationError: When the resolved file is malformed.
    """
    return read_capabilities_file(deployed_pack_root(workspace_root, pack_name), pack_name)


def find_pack_capability(capabilities: list[PackCapability], name: str) -> PackCapability | None:
    """Return the capability named *name*, or None when the pack declares no such name."""
    for capability in capabilities:
        if capability.name == name:
            return capability
    return None
