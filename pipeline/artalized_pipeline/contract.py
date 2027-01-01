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

from pathlib import Path

from .config_root import config_root
from .pack_resolution import (
    authored_pack_root,
    resolve_pack_directory,
    resolve_pack_file,
)
from .patched_assets import overlay_bundle_file

# Name a node bundle carries its contract under. A pack that ships no bundle
# ships the same contract flat as `contracts/<node>.json`; the install rewrote
# one into the other, and resolution accepts both.
CONTRACT_FILENAME = "contract.json"


class ContractValidationError(Exception):
    """Raised when a node contract file is missing or unreadable."""


def parse_node_reference(reference: str) -> tuple[str | None, str]:
    """Split a node reference into ``(pack_name, node_name)``.

    A bare reference ``<node>`` returns ``(None, <node>)`` and resolves in the
    user-owned namespace at ``.artalized/nodes/<node>/``. A qualified
    reference ``<pack>:<node>`` returns ``(<pack>, <node>)`` and resolves
    through the pack's layers -- its authored or fetched directory, or the
    platform pack source for a first-party pack. The two forms address
    distinct identifiers; no shadowing between them is possible.

    Args:
        reference: A bare or qualified node reference string.

    Returns:
        ``(pack_name_or_None, node_name)``.

    Raises:
        ContractValidationError: If the reference is empty, contains an
            empty pack or node component, or contains more than one colon.
    """
    if not reference or not reference.strip():
        raise ContractValidationError(
            "Node reference is empty; expected '<node>' or '<pack>:<node>'"
        )
    if ":" not in reference:
        return None, reference
    parts = reference.split(":")
    if len(parts) != 2:
        raise ContractValidationError(
            f"Node reference '{reference}' is malformed; "
            f"expected '<node>' or '<pack>:<node>' (single colon only)"
        )
    pack, node = parts
    if not pack:
        raise ContractValidationError(
            f"Node reference '{reference}' is malformed; pack name is empty"
        )
    if not node:
        raise ContractValidationError(
            f"Node reference '{reference}' is malformed; node name is empty"
        )
    return pack, node


def node_directory(workspace_root: Path, reference: str) -> Path:
    """Resolve a node reference to the directory that answers it.

    Bare references resolve under the user-owned namespace; qualified
    references resolve through the pack's layers -- the workspace's authored
    directory, then its fetched directory, then the platform source of a
    first-party pack.

    When no layer holds the node, the authored-layer path is returned: the
    caller is about to report a missing node, and the authored address is the
    default location a workspace-owned pack takes.

    Args:
        workspace_root: Root of the target workspace.
        reference: Bare ``<node>`` or qualified ``<pack>:<node>`` reference.

    Returns:
        Absolute path to the node directory (not guaranteed to exist).

    Raises:
        ContractValidationError: If the reference is malformed.
    """
    pack, node = parse_node_reference(reference)
    if pack is None:
        return config_root(workspace_root) / "nodes" / node
    resolved = resolve_pack_directory(workspace_root, pack, "nodes", node)
    if resolved is not None:
        return resolved
    return authored_pack_root(workspace_root, pack) / "nodes" / node


def node_artifact(workspace_root: Path, reference: str, filename: str) -> Path | None:
    """Return a file inside a node's bundle, or ``None`` when it is absent.

    One layout alias is honoured, because the pack install performs the same
    rewrite: a pack may ship a node's contract either inside the bundle as
    ``nodes/<node>/contract.json`` or, for a pack that ships no bundle at all,
    flat as ``contracts/<node>.json``. Installing rewrote the second into the
    first, so resolving a pack in place has to accept both or a pack whose nodes
    are contracts-only would resolve when installed and not when resolved from
    the platform.

    Args:
        workspace_root: Root of the target workspace.
        reference: Bare or qualified node reference.
        filename: File inside the node bundle (e.g. ``context.md``).

    While a node executes under a run-scoped patched copy of its assets
    (REQ-PIPELINE-097), that node's own ``context.md`` / ``contract.json``
    resolve to the patched file instead of the installed one.

    Returns:
        The resolved file, or ``None``.

    Raises:
        ContractValidationError: If the reference is malformed.
    """
    patched = overlay_bundle_file(reference, filename)
    if patched is not None:
        return patched
    pack, node = parse_node_reference(reference)
    if pack is None:
        candidate = config_root(workspace_root) / "nodes" / node / filename
        return candidate if candidate.is_file() else None
    resolved = resolve_pack_file(workspace_root, pack, "nodes", node, filename)
    if resolved is not None:
        return resolved
    if filename == CONTRACT_FILENAME:
        return resolve_pack_file(workspace_root, pack, "contracts", f"{node}.json")
    return None


def validate_workflow_directory(workspace_root: Path, reference: str) -> None:
    """Raise ContractValidationError when a node reference resolves to nothing.

    Accepts either a bare reference (resolves in the user-owned namespace)
    or a qualified ``<pack>:<node>`` reference (resolves through the pack's
    layers -- the workspace copy of an installed pack, then the platform source
    of a first-party one).

    A pack that ships no node bundle and only a flat ``contracts/<node>.json``
    satisfies this too: that is the same node, in the layout the install used to
    rewrite, and refusing it would make a pack runnable only once copied.

    Args:
        workspace_root: Root of the target workspace.
        reference: Bare or qualified node reference.

    Raises:
        ContractValidationError: If the node resolves in no layer, or the
            reference is malformed.
    """
    workflow_dir = node_directory(workspace_root, reference)
    if not workflow_dir.is_dir():
        if node_artifact(workspace_root, reference, CONTRACT_FILENAME) is not None:
            return
        raise ContractValidationError(
            f"Workflow directory missing for '{reference}': expected {workflow_dir}, "
            f"or a '{CONTRACT_FILENAME}' the pack ships for that node"
        )
    stray = workflow_dir / "workflow.md"
    if stray.exists():
        raise ContractValidationError(
            f"node directory for '{reference}' contains a stray 'workflow.md': "
            f"workflow.md was renamed to agent.md"
        )
