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

"""HITL node annotation scan (REQ-PIPELINE-018).

The server validates HITL annotations at pipeline registration (AC-006,
AC-007) and exposes the scan result via the ``pipeline.scan_hitl`` WebSocket
message (AC-002). The scan walks the pipeline YAML in read-only mode (AC-004)
and returns one descriptor per HITL node.

This module is intentionally self-contained: the pipeline engine owns full
DAG validation, but the server cannot depend on the pipeline package at
import time (the two are independent uv projects), so HITL-specific logic
is duplicated here. The schema rules below must stay in sync with the
canonical engine implementation in ``pipeline/artalized_pipeline/engine.py``.

Nested ``pipeline:`` references are the exception to that duplication: they
resolve through this package's own ``pack_resolution`` mirror, so a pack
pipeline's HITL gates are discoverable here exactly as the engine discovers
them -- a flat-namespace-only lookup here would silently return no HITL nodes
for every pack-resolved nested pipeline.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from .pack_resolution import resolve_pipeline_reference

_VALID_HITL_INPUT_TYPES: frozenset[str] = frozenset({"text", "choice"})
_VALID_INPUT_TYPES: frozenset[str] = frozenset(
    {"text", "choice", "number", "boolean", "branch", "session"}
)
_VALID_SOURCES: frozenset[str] = frozenset({"external", "hitl", "caller", "context"})

# Declarable field names for a pipeline-level `context:` block (REQ-UI-063
# AC-003). Must stay in sync with the pipeline engine's own
# `VALID_CONTEXT_FIELDS` (`pipeline/artalized_pipeline/models.py`) and the
# `InvocationContext` contract (`server/artalized_server/invocation_context.py`);
# `exec_cwd` is server-resolved only and is deliberately excluded.
_VALID_CONTEXT_FIELDS: frozenset[str] = frozenset({"cwd", "branch", "worktree", "repo_root"})
_VALID_CONTEXT_MODES: frozenset[str] = frozenset({"relevant"})

# Friendly launcher labels for each declarable context field, keyed by field
# name. The pipeline author declares no label of their own for a context
# field (unlike a regular `inputs:` entry) — the block only names which
# fields are relevant, so the launcher form needs a sensible default.
_CONTEXT_FIELD_LABELS: dict[str, str] = {
    "cwd": "Working directory",
    "branch": "Branch",
    "worktree": "Worktree",
    "repo_root": "Repository root",
}

_FAN_OUT_TYPE = "fan-out"
_HITL_TYPE = "hitl"
_PIPELINE_TYPE = "pipeline"

# Keys that identify the legacy HITL dict-form input: block (REQ-PIPELINE-037 AC-003).
_LEGACY_HITL_INPUT_KEYS: frozenset[str] = frozenset({"input_id", "label", "from", "type"})

# Matches ${nodes.<id>.<key>} tokens in map-form input: values (REQ-PIPELINE-028).
_NODES_EXPR_RE = re.compile(r"\$\{nodes\.([^.}]+)\.[^}]+\}")


class HitlScanError(ValueError):
    """Raised when the pipeline YAML contains malformed HITL annotations.

    Carries an optional ``field`` identifier so the WebSocket error envelope
    can surface which field tripped the validator.
    """

    def __init__(self, message: str, field: str | None = None) -> None:
        super().__init__(message)
        self.field = field


@dataclass
class HitlInputDescriptor:
    """One entry in a ``pipeline.scan_hitl`` response."""

    node_id: str
    input_id: str
    label: str
    type: str
    dynamic: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "input_id": self.input_id,
            "label": self.label,
            "type": self.type,
            "dynamic": self.dynamic,
        }


@dataclass
class InputDescriptor:
    """One entry in a ``pipeline.scan_inputs`` response (REQ-SERVER-019).

    Represents a unified pipeline-level input declared in the ``inputs:``
    block (REQ-PIPELINE-035). The ``source`` field distinguishes inputs that
    must be supplied at trigger time (``external``) from inputs linked to an
    interactive HITL node (``hitl``). ``has_default`` is an internal flag used
    for trigger-time validation; ``default`` holds the declared default value
    (meaningful only when ``has_default`` is True).
    """

    input_id: str
    label: str
    type: str
    source: str
    dynamic: bool
    hitl_node: str | None = None
    choices: list[str] | None = None
    has_default: bool = False
    default: Any = None

    @property
    def required(self) -> bool:
        """Whether a launcher must collect a value before trigger (AC-008).

        An ``external`` input with no declared default is required. ``hitl``
        sourced inputs and ``dynamic: true`` inputs (fan-out descendants whose
        cardinality is unknown until run time) are never required.
        """
        return self.source == "external" and not self.dynamic and not self.has_default

    def to_dict(self, *, include_optionality: bool = False) -> dict[str, Any]:
        """Serialise the descriptor for a WebSocket response.

        When ``include_optionality`` is True (the ``pipeline.scan_inputs``
        path, AC-008) the result carries ``required`` on every entry and
        ``default`` when a default is declared. The legacy ``pipeline.scan_hitl``
        path leaves the flag False so its descriptor shape is unaffected.
        """
        result: dict[str, Any] = {
            "input_id": self.input_id,
            "label": self.label,
            "type": self.type,
            "source": self.source,
            "dynamic": self.dynamic,
        }
        if self.hitl_node is not None:
            result["hitl_node"] = self.hitl_node
        if self.choices is not None:
            result["choices"] = self.choices
        if include_optionality:
            result["required"] = self.required
            if self.has_default:
                result["default"] = self.default
        return result


def scan_pipeline_yaml(yaml_path: Path) -> list[HitlInputDescriptor]:
    """Parse the pipeline YAML and return HITL descriptors.

    Performs all HITL-specific validation:
    - every ``type: hitl`` node carries a ``hitl`` mapping (AC-007, REQ-PIPELINE-037)
    - the mapping has non-empty ``input_id``, ``label``, ``type``
    - ``type`` is one of ``text`` or ``choice``
    - ``input_id`` values are unique across the pipeline (AC-006)
    - the legacy ``input:`` dict-form containing HITL metadata keys is rejected (AC-003)

    Computes ``dynamic: True`` when the HITL node is transitively downstream
    of a ``fan-out`` node (AC-003). Read-only: no SQLite writes, no node
    script invocation (AC-004).

    Raises:
        HitlScanError: When any rule above is violated. The pipeline does
            not transition to the registered state (Fail Fast at Startup).
        FileNotFoundError, OSError, yaml.YAMLError: Propagated unchanged
            so the caller can decide how to surface infrastructure faults
            (these are distinct from HITL annotation errors).
    """
    with yaml_path.open(encoding="utf-8") as handle:
        raw = yaml.safe_load(handle)
    cfg = (raw or {}).get("pipeline") or {}
    nodes_map = cfg.get("nodes") or {}
    if not isinstance(nodes_map, dict):
        return []

    descriptors: list[HitlInputDescriptor] = []
    seen_input_ids: dict[str, str] = {}
    for node_id, node_data in nodes_map.items():
        if not isinstance(node_data, dict):
            continue
        if node_data.get("type") != _HITL_TYPE:
            continue
        _reject_legacy_hitl_input(node_id, node_data)
        hitl_meta = _parse_hitl_block(node_id, node_data)
        if hitl_meta.input_id in seen_input_ids:
            raise HitlScanError(
                f"node '{node_id}': duplicate HITL 'input_id' "
                f"'{hitl_meta.input_id}' — already declared by node "
                f"'{seen_input_ids[hitl_meta.input_id]}'",
                field="input_id",
            )
        seen_input_ids[hitl_meta.input_id] = node_id
        descriptors.append(
            HitlInputDescriptor(
                node_id=node_id,
                input_id=hitl_meta.input_id,
                label=hitl_meta.label,
                type=hitl_meta.type,
                dynamic=_has_fan_out_ancestor(node_id, nodes_map),
            )
        )
    return descriptors


def scan_pipeline_inputs(yaml_path: Path) -> list[InputDescriptor]:
    """Parse the pipeline YAML ``inputs:`` block and return unified descriptors.

    Reads the top-level ``inputs:`` map declared per REQ-PIPELINE-035 and
    returns one :class:`InputDescriptor` per entry. For ``source: hitl``
    entries, computes ``dynamic: True`` when the linked node is transitively
    downstream of a ``fan-out`` node. Read-only: no SQLite writes, no node
    script invocations.

    Returns an empty list when the pipeline YAML carries no ``inputs:`` block.

    Raises:
        HitlScanError: When the ``inputs:`` block is malformed.
        FileNotFoundError, OSError, yaml.YAMLError: Propagated unchanged.
    """
    with yaml_path.open(encoding="utf-8") as handle:
        raw = yaml.safe_load(handle)
    cfg = (raw or {}).get("pipeline") or {}
    inputs_map = cfg.get("inputs") or {}
    if not isinstance(inputs_map, dict):
        return []
    nodes_map = cfg.get("nodes") or {}
    if not isinstance(nodes_map, dict):
        nodes_map = {}

    descriptors: list[InputDescriptor] = []
    seen_input_ids: set[str] = set()
    for raw_id, entry in inputs_map.items():
        input_id = str(raw_id).strip()
        if not input_id:
            raise HitlScanError("inputs: block contains an empty input_id key", field="inputs")
        if not isinstance(entry, dict):
            raise HitlScanError(
                f"input '{input_id}': entry must be a mapping",
                field=f"inputs.{input_id}",
            )
        if input_id in seen_input_ids:
            raise HitlScanError(f"duplicate input_id '{input_id}' in inputs: block", field="inputs")
        seen_input_ids.add(input_id)

        label = entry.get("label")
        if not isinstance(label, str) or not label.strip():
            raise HitlScanError(
                f"input '{input_id}': 'label' must be a non-empty string",
                field=f"inputs.{input_id}.label",
            )

        raw_type = entry.get("type")
        if raw_type not in _VALID_INPUT_TYPES:
            raise HitlScanError(
                f"input '{input_id}': 'type' must be one of "
                f"{sorted(_VALID_INPUT_TYPES)}; got {raw_type!r}",
                field=f"inputs.{input_id}.type",
            )

        source = entry.get("source")
        if source not in _VALID_SOURCES:
            raise HitlScanError(
                f"input '{input_id}': 'source' must be one of "
                f"{sorted(_VALID_SOURCES)}; got {source!r}",
                field=f"inputs.{input_id}.source",
            )

        hitl_node: str | None = None
        dynamic = False
        if source == "hitl":
            raw_hitl_node = entry.get("hitl_node")
            if not isinstance(raw_hitl_node, str) or not raw_hitl_node.strip():
                raise HitlScanError(
                    f"input '{input_id}' with source 'hitl' requires a non-empty 'hitl_node'",
                    field=f"inputs.{input_id}.hitl_node",
                )
            hitl_node = raw_hitl_node.strip()
            dynamic = _has_fan_out_ancestor(hitl_node, nodes_map)

        choices: list[str] | None = None
        if raw_type == "choice":
            raw_choices = entry.get("choices")
            if not isinstance(raw_choices, list) or not raw_choices:
                raise HitlScanError(
                    f"input '{input_id}' with type 'choice' requires a non-empty 'choices' list",
                    field=f"inputs.{input_id}.choices",
                )
            choices = [str(c) for c in raw_choices]

        descriptors.append(
            InputDescriptor(
                input_id=input_id,
                label=label.strip(),
                type=raw_type,
                source=source,
                dynamic=dynamic,
                hitl_node=hitl_node,
                choices=choices,
                has_default="default" in entry,
                default=entry.get("default"),
            )
        )

    return descriptors


def scan_pipeline_context(yaml_path: Path) -> list[InputDescriptor]:
    """Parse the pipeline YAML ``context:`` block and return unified descriptors.

    Reads the top-level ``context:`` map declared per REQ-UI-063 AC-003 — the
    subset of ``InvocationContext`` fields (``cwd``, ``branch``, ``worktree``,
    ``repo_root``) this pipeline's launch dialog should expose — and returns
    one :class:`InputDescriptor` per declared field, with ``source="context"``.
    A context-sourced descriptor is never ``required`` (``InputDescriptor.required``
    already excludes any non-``"external"`` source): the field always falls
    back to the run's ambient/absent invocation context rather than blocking
    the trigger, matching the terminal-trigger behaviour it generalises.

    Returns an empty list when the pipeline YAML carries no ``context:`` block.

    Raises:
        HitlScanError: When the ``context:`` block is malformed (not a
            mapping, an unknown field name, a value other than
            ``"relevant"``, or a field name colliding with an ``inputs:``
            entry — mirrors the engine's own ``_parse_pipeline_context``
            collision rule so a declaration rejected at run startup is
            rejected identically here, before registration).
        FileNotFoundError, OSError, yaml.YAMLError: Propagated unchanged.
    """
    with yaml_path.open(encoding="utf-8") as handle:
        raw = yaml.safe_load(handle)
    cfg = (raw or {}).get("pipeline") or {}
    context_map = cfg.get("context") or {}
    if not isinstance(context_map, dict):
        raise HitlScanError(
            "'context' must be a mapping of field_name: 'relevant'", field="context"
        )
    if not context_map:
        return []
    inputs_map = cfg.get("inputs") or {}
    declared_input_ids = set(inputs_map) if isinstance(inputs_map, dict) else set()

    descriptors: list[InputDescriptor] = []
    for raw_field, raw_mode in context_map.items():
        if not isinstance(raw_field, str) or raw_field not in _VALID_CONTEXT_FIELDS:
            raise HitlScanError(
                f"'context' field {raw_field!r} must be one of {sorted(_VALID_CONTEXT_FIELDS)}",
                field="context",
            )
        if not isinstance(raw_mode, str) or raw_mode not in _VALID_CONTEXT_MODES:
            raise HitlScanError(
                f"'context.{raw_field}' must be one of {sorted(_VALID_CONTEXT_MODES)}; "
                f"got {raw_mode!r}",
                field=f"context.{raw_field}",
            )
        if raw_field in declared_input_ids:
            raise HitlScanError(
                f"'context.{raw_field}' collides with an already-declared "
                f"'inputs.{raw_field}'; a context field name must be exclusive "
                f"to the 'context' block",
                field=f"context.{raw_field}",
            )
        descriptors.append(
            InputDescriptor(
                input_id=raw_field,
                label=_CONTEXT_FIELD_LABELS[raw_field],
                type="branch" if raw_field == "branch" else "text",
                source="context",
                dynamic=False,
                has_default=True,
                default="",
            )
        )

    return descriptors


def derive_pipeline_traits(yaml_path: Path, workspace_root: Path) -> dict[str, bool]:
    """Derive the pipeline's trait set from its node graph.

    The trait set is intentionally minimal: exactly one boolean, ``interactive``,
    true when any node of the pipeline — or of any pipeline it invokes through a
    ``type: pipeline`` node, transitively — declares ``interactive: true``. The
    trait is *derived* rather than declared so it cannot drift from the nodes it
    describes, and it is a fact about the pipeline, never a policy: callers use
    it to warn, never to block.

    Resolution of a nested ``pipeline: <name>`` reference mirrors the engine's
    search order. A reference that cannot be resolved or parsed contributes
    nothing rather than failing the scan — nested-reference validation belongs to
    the engine, and a trait is advisory.

    Read-only: parses YAML, runs no node script and writes no state.
    """
    interactive = _pipeline_declares_interactive(yaml_path, workspace_root, set())
    return {"interactive": interactive}


def _pipeline_declares_interactive(
    yaml_path: Path, workspace_root: Path, visiting: set[Path]
) -> bool:
    """Return True when this pipeline or any it invokes has an interactive node.

    ``visiting`` carries the resolved paths already on the traversal chain so a
    cyclic nested reference terminates instead of recursing forever; a malformed
    pipeline that the engine would reject at startup must not hang the scan.
    """
    resolved = yaml_path.resolve()
    if resolved in visiting:
        return False
    visiting.add(resolved)

    nodes_map = _read_nodes_map(yaml_path)
    nested_names: list[str] = []
    for node_data in nodes_map.values():
        if not isinstance(node_data, dict):
            continue
        if node_data.get("interactive") is True:
            return True
        if node_data.get("type") == _PIPELINE_TYPE:
            name = node_data.get(_PIPELINE_TYPE)
            if isinstance(name, str) and name.strip():
                nested_names.append(name.strip())

    for name in nested_names:
        nested = resolve_pipeline_reference(workspace_root, name)
        if nested is None:
            continue
        nested_path = nested.path
        if _pipeline_declares_interactive(nested_path, workspace_root, visiting):
            return True
    return False


def _read_nodes_map(yaml_path: Path) -> dict:
    """Return the pipeline's raw ``nodes`` map, or an empty map when unreadable.

    An unreadable or malformed pipeline yields no traits rather than raising:
    the trait derivation is advisory metadata attached to an existing response,
    so it must never turn a working scan into an error.
    """
    try:
        with yaml_path.open(encoding="utf-8") as handle:
            raw = yaml.safe_load(handle)
    except (FileNotFoundError, OSError, yaml.YAMLError):
        return {}
    cfg = (raw or {}).get("pipeline") or {}
    nodes_map = cfg.get("nodes") or {}
    if not isinstance(nodes_map, dict):
        return {}
    return nodes_map


@dataclass
class _ParsedHitlBlock:
    input_id: str
    label: str
    type: str


def _reject_legacy_hitl_input(node_id: str, node_data: dict) -> None:
    """Raise HitlScanError when ``input:`` carries the deprecated HITL dict-form.

    The legacy shape embedded HITL metadata (``input_id``, ``label``, ``type``,
    ``from``) directly inside ``input:``.  REQ-PIPELINE-037 AC-003 requires
    rejecting this form with a structured error that names the deprecated keys.
    """
    raw_input = node_data.get("input")
    if not isinstance(raw_input, dict):
        return
    deprecated_keys = _LEGACY_HITL_INPUT_KEYS & set(raw_input.keys())
    if not deprecated_keys:
        return
    raise HitlScanError(
        f"node '{node_id}': 'hitl' node 'input:' contains deprecated HITL keys "
        f"{sorted(deprecated_keys)} — move 'input_id', 'label', 'type' to a "
        f"'hitl:' block and express upstream references as "
        f"'{{param: \"${{nodes.<id>.output}}\"}}' in 'input:'",
        field="input",
    )


def _parse_hitl_block(node_id: str, node_data: dict) -> _ParsedHitlBlock:
    raw_hitl = node_data.get("hitl")
    if not isinstance(raw_hitl, dict):
        raise HitlScanError(
            f"node '{node_id}': 'hitl' node requires a 'hitl:' block "
            f"(mapping with 'input_id', 'label', 'type')",
            field="hitl",
        )
    input_id = raw_hitl.get("input_id")
    if not isinstance(input_id, str) or not input_id.strip():
        raise HitlScanError(
            f"node '{node_id}': 'hitl' block requires non-empty 'input_id'",
            field="hitl.input_id",
        )
    label = raw_hitl.get("label")
    if not isinstance(label, str) or not label.strip():
        raise HitlScanError(
            f"node '{node_id}': 'hitl' block requires non-empty 'label'",
            field="hitl.label",
        )
    raw_type = raw_hitl.get("type")
    if not isinstance(raw_type, str) or raw_type not in _VALID_HITL_INPUT_TYPES:
        raise HitlScanError(
            f"node '{node_id}': 'hitl' block 'type' must be one of "
            f"{sorted(_VALID_HITL_INPUT_TYPES)}; got {raw_type!r}",
            field="hitl.type",
        )
    return _ParsedHitlBlock(
        input_id=input_id.strip(),
        label=label.strip(),
        type=raw_type,
    )


def _has_fan_out_ancestor(start_node_id: str, nodes_map: dict) -> bool:
    """Return True if any transitive upstream of ``start_node_id`` is a fan-out.

    The upstream reference is extracted from the map-form
    ``input: {param: "${nodes.<id>.<key>}"}`` for all node types (REQ-PIPELINE-037).
    ``visited`` guards against pathological cycles; well-formed pipelines are
    acyclic but the scan must not loop forever if a malformed YAML slips through.
    """
    visited: set[str] = set()
    current = start_node_id
    while True:
        upstream_id = _upstream_node_id(nodes_map.get(current))
        if upstream_id is None:
            return False
        if upstream_id in visited:
            return False
        visited.add(upstream_id)
        upstream = nodes_map.get(upstream_id)
        if not isinstance(upstream, dict):
            return False
        if upstream.get("type") == _FAN_OUT_TYPE:
            return True
        current = upstream_id


def _upstream_node_id(node_data: Any) -> str | None:
    """Extract the immediate upstream node id from a raw node mapping.

    Returns ``None`` when the node has no upstream graph edge or when the
    edge is unparseable. All node types — including HITL (REQ-PIPELINE-037) —
    express upstream edges via the map form
    ``input: {param: "${nodes.<id>.<key>}"}`` (REQ-PIPELINE-028).
    """
    if not isinstance(node_data, dict):
        return None
    input_val = node_data.get("input")
    if isinstance(input_val, str):
        return _split_node_ref(input_val)
    if isinstance(input_val, dict):
        for expr_val in input_val.values():
            if not isinstance(expr_val, str):
                continue
            m = _NODES_EXPR_RE.search(expr_val)
            if m:
                return m.group(1)
    return None


def _split_node_ref(raw: Any) -> str | None:
    """Extract the upstream node id from a legacy string edge ``<node>.<output>``."""
    if not isinstance(raw, str) or "." not in raw:
        return None
    upstream, _, _ = raw.partition(".")
    upstream = upstream.strip()
    return upstream or None
