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

"""Classify a pack update as a compatible or a breaking change to its contracts.

A pack's `supported_artalized_version` says whether the *platform* can run it.
Nothing said whether a workspace's own pipelines can still run it: a pack that
drops an output field, narrows its type, or repoints a node's input is perfectly
compatible with the platform and silently breaks every pipeline downstream of
that node.

This module answers that second question. It reads the node contracts a pack
declares -- the version already installed in a workspace, and the version an
install is about to write -- and reports the differences that break a consumer.
It is a pure unit: it takes directories, returns a verdict, and never decides
what to do about one. The refusal and the opt-in live with the install, in
`deploy`.

What counts as breaking is a closed set, because an open one would make every
cosmetic edit an operator's problem:

* ``node_removed`` -- a node the pack no longer declares a contract for.
* ``output_field_removed`` -- a declared output key that is gone.
* ``output_type_narrowed`` -- an output key whose type accepts less than it did.
* ``output_field_newly_required`` -- an output key a consumer may now not omit,
  whether it turned required or arrived required.
* ``input_declaration_changed`` -- any change to a node's ``input`` label.
* ``contract_unreadable`` -- a contract that changed and cannot be parsed, so
  nothing about it could be compared.

Everything else -- a description, an added optional output field, a widened
type, a file that is not a contract at all -- is compatible and installs with
no ceremony.

Classification fails closed, which is what the last kind is for. A type change
this module cannot prove to be a widening is reported as a narrowing rather
than waved through, and a contract that cannot be parsed *and has changed* is
reported as unclassifiable rather than skipped: an install that cannot read
what it is replacing has not shown the replacement to be safe. A contract that
is equally unreadable on both sides is not part of the update at all and is
left alone -- refusing over it would hold an unrelated pre-existing defect
against every future install.
"""

import json
from dataclasses import dataclass, field
from pathlib import Path

from .output_schema import (
    OutputField,
    OutputSchemaError,
    parse_output_schema,
    type_accepts_value,
)

# Filename a deployed node's contract is written under inside the pack namespace.
CONTRACT_FILENAME = "contract.json"

# Breaking change kinds, in the order a summary reports them: the node-level
# verdict first, then the field-level ones, then the input label.
NODE_REMOVED = "node_removed"
OUTPUT_FIELD_REMOVED = "output_field_removed"
OUTPUT_TYPE_NARROWED = "output_type_narrowed"
OUTPUT_FIELD_NEWLY_REQUIRED = "output_field_newly_required"
INPUT_DECLARATION_CHANGED = "input_declaration_changed"
CONTRACT_UNREADABLE = "contract_unreadable"


@dataclass(frozen=True)
class NodeContract:
    """The half of a node contract an update can break.

    Attributes:
        input: The node's ``input`` declaration, as the author wrote it, or
            ``None`` when the contract declares none. It is a free-form label
            rather than a typed map, so it is compared verbatim.
        output: The node's parsed output schema, keyed by output name.
        unreadable: Why the contract could not be parsed, or ``None`` when it
            parsed. A contract that cannot be read carries an empty schema and
            this reason, so the diff can report it instead of silently treating
            the node as declaring nothing.
        raw: The contract file's bytes as text, or ``None`` when the file could
            not be read at all. It is what decides whether an unreadable
            contract is *part of this update* -- one that is equally broken
            before and after has not changed and refuses nothing.
    """

    input: str | None = None
    output: dict[str, OutputField] = field(default_factory=dict)
    unreadable: str | None = None
    raw: str | None = None


@dataclass(frozen=True)
class ContractChange:
    """One breaking difference between two revisions of a pack's contracts.

    Attributes:
        node: Name of the node whose contract changed.
        kind: One of the module's breaking-kind constants.
        detail: One line naming what changed, phrased for an operator who has
            not read either contract.
    """

    node: str
    kind: str
    detail: str


@dataclass(frozen=True)
class ContractDiff:
    """The verdict on one pack update.

    Attributes:
        pack: Install name of the pack the update targets.
        installed_version: The version the workspace holds.
        incoming_version: The version the install would write.
        breaking: Every breaking change found, ordered by node then by the
            order the kinds are checked in. Empty means the update is
            compatible.
    """

    pack: str
    installed_version: str
    incoming_version: str
    breaking: tuple[ContractChange, ...] = ()

    def is_breaking(self) -> bool:
        """Return True when the update would break at least one consumer."""
        return bool(self.breaking)

    def summary(self) -> str:
        """Render the breaking changes as an indented, one-line-per-change block.

        Returns the empty string for a compatible update, so a caller can
        append it unconditionally.
        """
        return "\n".join(
            f"  {change.node}: {change.kind} -- {change.detail}" for change in self.breaking
        )


def _read_contract(contract_path: Path, node: str) -> NodeContract:
    """Parse one node contract, recording rather than raising on a bad one."""
    try:
        raw = contract_path.read_text()
    except OSError as exc:
        return NodeContract(unreadable=f"{contract_path} cannot be read: {exc}")
    try:
        document = json.loads(raw)
    except json.JSONDecodeError as exc:
        return NodeContract(unreadable=f"{contract_path} is not valid JSON: {exc}", raw=raw)
    if not isinstance(document, dict):
        return NodeContract(unreadable=f"{contract_path} is not a JSON object", raw=raw)
    declared_input = document.get("input")
    normalized_input = declared_input if isinstance(declared_input, str) else None
    try:
        output = parse_output_schema(document.get("output"), f"contract '{node}'")
    except OutputSchemaError as exc:
        return NodeContract(input=normalized_input, unreadable=str(exc), raw=raw)
    return NodeContract(input=normalized_input, output=output, raw=raw)


def read_installed_contracts(pack_root: Path) -> dict[str, NodeContract]:
    """Return the node contracts an installed pack namespace holds.

    Deploy lands every contract at `nodes/<node>/contract.json`, whichever form
    the pack source shipped it in, so the installed side needs only one rule.

    Args:
        pack_root: Path to `.artalized/packs-fetched/<pack>/` in a workspace.

    Returns:
        Mapping of node name to its contract. Empty when the pack declares no
        node contracts, or is not installed at all.
    """
    nodes_dir = pack_root / "nodes"
    if not nodes_dir.is_dir():
        return {}
    contracts: dict[str, NodeContract] = {}
    for entry in sorted(nodes_dir.iterdir()):
        contract_path = entry / CONTRACT_FILENAME
        if entry.is_dir() and contract_path.is_file():
            contracts[entry.name] = _read_contract(contract_path, entry.name)
    return contracts


def read_source_contracts(pack_dir: Path) -> dict[str, NodeContract]:
    """Return the node contracts a pack source would install.

    Mirrors the two shapes `deploy_pack_from_source` copies from, and their
    precedence: a flat `contracts/<node>.json` is written first and a
    `nodes/<node>/` bundle *replaces the whole node directory* afterwards. So a
    pack shipping both for one node installs the bundle's contract -- and a
    bundle shipping no `contract.json` of its own leaves the node with no
    contract at all, because the replace took the flat one with it.

    Reading the source this way -- rather than diffing the raw directories --
    is what makes the verdict describe the workspace the install would leave
    behind rather than the archive it came from.

    Args:
        pack_dir: Directory holding the pack source (contains manifest.json).

    Returns:
        Mapping of node name to the contract that would be installed for it.
    """
    contracts: dict[str, NodeContract] = {}
    contracts_dir = pack_dir / "contracts"
    if contracts_dir.is_dir():
        for src in sorted(contracts_dir.iterdir()):
            if src.is_file() and src.suffix == ".json":
                contracts[src.stem] = _read_contract(src, src.stem)
    nodes_dir = pack_dir / "nodes"
    if nodes_dir.is_dir():
        for entry in sorted(nodes_dir.iterdir()):
            if not entry.is_dir():
                continue
            # Deploy replaces the node directory wholesale, so the flat contract
            # written a moment earlier does not survive the bundle whether or not
            # the bundle carries a replacement. Dropping it first is what keeps a
            # node that silently loses its contract readable as a removal rather
            # than as no change at all.
            contracts.pop(entry.name, None)
            contract_path = entry / CONTRACT_FILENAME
            if contract_path.is_file():
                contracts[entry.name] = _read_contract(contract_path, entry.name)
    return contracts


def _is_widening(installed: OutputField, incoming: OutputField) -> bool:
    """Return True when the incoming type accepts everything the installed one did.

    Only two widenings are recognised, and both are provable from the
    declaration alone: keeping the same non-enum type, and relaxing an enum
    into a type that still admits every value the enum permitted -- a superset
    enum, or a base type each of those values satisfies. Every other type change
    -- including one between two unrelated scalar types -- is left to the caller
    to report as a narrowing, because nothing in the declaration shows a
    consumer of the old type can read the new one.

    Relaxing an enum is checked against its values rather than assumed: an enum
    value is always a scalar, so retyping an enum to `object` or `list` admits
    none of the values it permitted, and an enum of numbers retyped to `string`
    admits none either. Those are narrowings that happen to look like a
    loosened constraint.
    """
    if installed.type == "enum" and incoming.type == "enum":
        return set(installed.values).issubset(set(incoming.values))
    if installed.type == "enum":
        return all(type_accepts_value(incoming.type, value) for value in installed.values)
    if incoming.type == "enum":
        return False
    return installed.type == incoming.type


def _diff_output_schema(
    node: str,
    installed: dict[str, OutputField],
    incoming: dict[str, OutputField],
) -> list[ContractChange]:
    """Return the breaking differences between two revisions of one output schema."""
    changes: list[ContractChange] = []
    for key in sorted(installed):
        if key not in incoming:
            changes.append(
                ContractChange(
                    node=node,
                    kind=OUTPUT_FIELD_REMOVED,
                    detail=f"output '{key}' is no longer declared",
                )
            )
    for key in sorted(installed):
        if key not in incoming:
            continue
        before, after = installed[key], incoming[key]
        if not _is_widening(before, after):
            changes.append(
                ContractChange(
                    node=node,
                    kind=OUTPUT_TYPE_NARROWED,
                    detail=(
                        f"output '{key}' accepts less than it did: "
                        f"{_render_type(before)} -> {_render_type(after)}"
                    ),
                )
            )
    for key in sorted(incoming):
        if not incoming[key].required:
            continue
        before = installed.get(key)
        if before is None:
            changes.append(
                ContractChange(
                    node=node,
                    kind=OUTPUT_FIELD_NEWLY_REQUIRED,
                    detail=f"output '{key}' is new and required",
                )
            )
        elif not before.required:
            changes.append(
                ContractChange(
                    node=node,
                    kind=OUTPUT_FIELD_NEWLY_REQUIRED,
                    detail=f"output '{key}' turned from optional into required",
                )
            )
    return changes


def _render_type(spec_field: OutputField) -> str:
    """Render a field's type for a diff message, showing an enum's permitted values."""
    if spec_field.type != "enum":
        return spec_field.type
    return f"enum{list(spec_field.values)}"


def _diff_node(node: str, installed: NodeContract, incoming: NodeContract) -> list[ContractChange]:
    """Return the breaking differences between two revisions of one node contract."""
    unclassifiable = installed.unreadable is not None or incoming.unreadable is not None
    if unclassifiable and installed.raw == incoming.raw:
        # Equally broken before and after: this node is not part of the update,
        # so a defect that predates it is not this install's to refuse.
        return []
    if unclassifiable:
        reason = installed.unreadable or incoming.unreadable
        return [
            ContractChange(
                node=node,
                kind=CONTRACT_UNREADABLE,
                detail=(
                    f"the contract changed but could not be compared, so the "
                    f"update cannot be shown to be safe: {reason}"
                ),
            )
        ]
    changes = _diff_output_schema(node, installed.output, incoming.output)
    if installed.input != incoming.input:
        changes.append(
            ContractChange(
                node=node,
                kind=INPUT_DECLARATION_CHANGED,
                detail=(
                    f"input declaration changed: {installed.input!r} -> "
                    f"{incoming.input!r}. An input label carries no schema, so no "
                    "change to it can be shown to be safe"
                ),
            )
        )
    return changes


def diff_pack_contracts(
    pack: str,
    installed_version: str,
    incoming_version: str,
    installed: dict[str, NodeContract],
    incoming: dict[str, NodeContract],
) -> ContractDiff:
    """Classify a pack update by diffing the node contracts of both revisions.

    Args:
        pack: Install name of the pack, for the verdict to name.
        installed_version: The version the workspace holds.
        incoming_version: The version the install would write.
        installed: Contracts read from the installed pack namespace.
        incoming: Contracts the incoming source would install.

    Returns:
        The verdict. `breaking` is empty for a compatible update -- a node that
        was added, a description that was reworded, an output field that arrived
        optional, or a type that was relaxed.
    """
    breaking: list[ContractChange] = []
    for node in sorted(installed):
        if node not in incoming:
            breaking.append(
                ContractChange(
                    node=node,
                    kind=NODE_REMOVED,
                    detail="the pack no longer declares a contract for this node",
                )
            )
            continue
        breaking.extend(_diff_node(node, installed[node], incoming[node]))
    return ContractDiff(
        pack=pack,
        installed_version=installed_version,
        incoming_version=incoming_version,
        breaking=tuple(breaking),
    )
