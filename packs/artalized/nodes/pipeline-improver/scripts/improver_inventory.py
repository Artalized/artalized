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

"""Behaviour inventory of an improver target (REQ-PLATFORM-061).

The inventory lists every observable effect the target has on its named
exercises: files written, git and pull-request operations, declared node
outputs, human interactions and decision points. Candidates are derived from
node instructions and contracts; the baseline trace confirms them and adds
whatever happened but was never declared.

Effect ids are ``<kind>:<node_id>:<key-or-path>``; effects that belong to the
run as a whole rather than one node use the node ``run``.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any

import yaml

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline-edit-common" / "scripts"))

import improver_backport  # noqa: E402
import improver_findings  # noqa: E402

RUN_NODE = "run"
_EXCERPT_CHARS = 120
_HUMAN_NODE_TYPES = {"review", "human", "hitl"}
_INTENT_PATTERNS: list[tuple[str, str, re.Pattern[str]]] = [
    ("git_operation", "commit", re.compile(r"git\s+commit", re.IGNORECASE)),
    ("git_operation", "push", re.compile(r"git\s+push", re.IGNORECASE)),
    ("pull_request", "pull_request", re.compile(r"gh\s+pr\s+create", re.IGNORECASE)),
    ("file_written", "*", re.compile(r"write_file|open\([^)]*['\"][wa]b?['\"]|\.write_text\(", re.IGNORECASE)),
]


def effect_id(kind: str, node: str, key: str) -> str:
    return f"{kind}:{node}:{key}"


def _effect(kind: str, node: str, key: str, source: str) -> dict[str, Any]:
    return {"id": effect_id(kind, node, key), "kind": kind, "node": node, "key": key, "source": source}


def _contract_output_keys(contract_name: str, workspace: Path) -> list[str]:
    candidates = [workspace / ".artalized" / "contracts" / f"{contract_name}.json"]
    candidates += sorted(workspace.glob(f"packs/*/contracts/{contract_name}.json"))
    candidates += sorted(workspace.glob(f".artalized/packs-fetched/*/contracts/{contract_name}.json"))
    for candidate in candidates:
        if candidate.is_file():
            try:
                output = json.loads(candidate.read_text(encoding="utf-8")).get("output") or {}
            except (OSError, ValueError):
                return []
            return list(output) if isinstance(output, dict) else []
    return []


def prompt_file_text(node: dict[str, Any], workspace: Path) -> str:
    """The text of an agent node's ``prompt_file``, or ``""`` when it is not on disk.

    A ``<pack>:<path>`` address is searched in the authored, fetched and
    in-repository pack layers; any other value is a workspace-relative path.
    """
    address = node.get("prompt_file")
    if not isinstance(address, str) or not address.strip():
        return ""
    pack, separator, pack_path = address.strip().partition(":")
    if separator:
        roots = [workspace / layer / pack for layer in (".artalized/packs", ".artalized/packs-fetched", "packs")]
        relative = Path(pack_path)
    else:
        roots = [workspace]
        relative = Path(address.strip())
    if relative.is_absolute() or ".." in relative.parts:
        return ""
    for root in roots:
        candidate = root / relative
        if candidate.is_file():
            return candidate.read_text(encoding="utf-8", errors="replace")
    return ""


def _node_text(node: dict[str, Any], workspace: Path) -> str:
    parts = [str(node.get(field) or "") for field in ("prompt", "instructions", "command", "script", "source")]
    parts.append(prompt_file_text(node, workspace))
    for field in ("context_file", "script_path", "path"):
        value = node.get(field)
        if isinstance(value, str) and (workspace / value).is_file():
            parts.append((workspace / value).read_text(encoding="utf-8", errors="replace"))
    context = node.get("context")
    if isinstance(context, str):
        parts.append(context)
    return "\n".join(parts)


def _source_label(provenance: dict[str, Any] | None) -> str:
    if provenance:
        return str(provenance.get("source_skill") or provenance.get("source") or provenance.get("skill") or "provenance")
    return "node_instructions"


def derive_declared_effects(pipeline_doc: dict[str, Any], workspace: Path) -> list[dict[str, Any]]:
    """Effects the target's own node instructions and contracts declare, unconfirmed."""
    workspace = Path(workspace)
    pipeline = pipeline_doc.get("pipeline", {}) or {}
    source = _source_label(pipeline.get("provenance") if isinstance(pipeline.get("provenance"), dict) else None)
    effects: dict[str, dict[str, Any]] = {}

    def add(kind: str, node: str, key: str) -> None:
        effects.setdefault(effect_id(kind, node, key), _effect(kind, node, key, source))

    for node_id, node in (pipeline.get("nodes") or {}).items():
        if not isinstance(node, dict):
            continue
        output_keys = list(node["outputs"]) if isinstance(node.get("outputs"), dict) else []
        if node.get("contract"):
            output_keys += _contract_output_keys(str(node["contract"]), workspace)
        for key in output_keys:
            add("declared_output", node_id, key)
        if node.get("type") in _HUMAN_NODE_TYPES:
            add("human_interaction", node_id, "interaction")
        if "when" in node:
            add("decision_point", node_id, "gate")
        if "retry" in node:
            add("decision_point", node_id, "retry")
        text = _node_text(node, workspace)
        for kind, key, pattern in _INTENT_PATTERNS:
            if pattern.search(text):
                add(kind, node_id if kind == "file_written" else RUN_NODE, key)
    return list(effects.values())


def _excerpt(value: Any) -> str:
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True)
    return text[:_EXCERPT_CHARS]


def _observations(trace: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Effect id -> {kind, node, key, evidence, value} for everything one run did."""
    observed: dict[str, dict[str, Any]] = {}

    def see(kind: str, node: str, key: str, evidence: str, value: Any = None) -> None:
        observed[effect_id(kind, node, key)] = {
            "kind": kind, "node": node, "key": key, "evidence": evidence, "value": value,
        }

    for entry in trace.get("files_written", []):
        see("file_written", RUN_NODE, entry["path"], f"{entry['path']} sha256:{entry['sha256'][:12]}")
    if trace.get("files_written"):
        first = trace["files_written"][0]
        see("file_written", "*", "*", f"{first['path']} sha256:{first['sha256'][:12]}")
    operations = trace.get("git_operations", {}) or {}
    commits = operations.get("commits") or []
    if commits:
        see("git_operation", RUN_NODE, "commit", f"{commits[0]['sha'][:12]} {commits[0]['subject']}")
    for ref in operations.get("local_refs") or []:
        see("git_operation", RUN_NODE, f"ref:{ref}", f"ref {ref}")
    if operations.get("remote_pushes"):
        see("git_operation", RUN_NODE, "push", ", ".join(operations["remote_pushes"]))
    if operations.get("pull_requests"):
        see("pull_request", RUN_NODE, "pull_request", operations["pull_requests"][0]["url"])
    for node_id, outputs in (trace.get("declared_outputs") or {}).items():
        for key, value in outputs.items():
            see("declared_output", node_id, key, f"{node_id}.{key}: {_excerpt(value)}", value)
    for item in trace.get("human_interactions", []):
        see("human_interaction", item["node_label"], "interaction", f"{item['node_label']} status={item['status']}")
    for point in trace.get("decision_points", []):
        key = "retry" if point["kind"] == "gated" and point.get("attempts", 0) > 1 else "gate"
        state = "ran" if point["ran"] else "skipped"
        see("decision_point", point["node"], key, f"{point['node']} {state}")
        if key == "retry":
            see("decision_point", point["node"], "gate", f"{point['node']} {state}")
    return observed


def confirm_against_trace(declared: list[dict[str, Any]], baseline_traces: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Confirm declared effects against every baseline run and add the undeclared ones observed."""
    per_run = [_observations(trace) for trace in baseline_traces]
    effects: dict[str, dict[str, Any]] = {item["id"]: dict(item) for item in declared}
    for observed in per_run:
        for identifier, seen in observed.items():
            if seen["kind"] == "file_written" and seen["node"] == "*":
                continue
            effects.setdefault(identifier, _effect(seen["kind"], seen["node"], seen["key"], "baseline_trace"))

    for identifier, effect in effects.items():
        hits = [observed[identifier] for observed in per_run if identifier in observed]
        if effect["kind"] == "file_written" and effect["key"] == "*":
            hits = [observed[effect["id"].replace(f":{effect['node']}:", ":*:", 1)]
                    for observed in per_run if effect["id"].replace(f":{effect['node']}:", ":*:", 1) in observed]
        effect["confirmed"] = bool(per_run) and len(hits) == len(per_run)
        effect["evidence"] = hits[0]["evidence"] if hits else ""
        effect["varies"] = bool(hits) and len(hits) < len(per_run)
        if effect["kind"] == "declared_output" and hits:
            effect["baseline_values"] = [hit["value"] for hit in hits]
    return list(effects.values())


def build_inventory(
    pipeline_path: str | Path, baseline_runs: list[dict[str, Any]], workspace: Path,
    exercise: str | None = None,
) -> dict[str, Any]:
    """The target's behaviour inventory: declared effects confirmed against the baseline traces.

    ``exercise`` names the exercise (or comma-joined exercises) the baseline ran.
    """
    pipeline_path = Path(pipeline_path)
    document = yaml.safe_load(pipeline_path.read_text(encoding="utf-8"))
    provenance = improver_backport.read_provenance(pipeline_path.read_text(encoding="utf-8"))
    declared = derive_declared_effects(document, Path(workspace))
    traces = [run["trace"] for run in baseline_runs if run.get("trace") is not None]
    return {
        "target_hash": improver_findings.content_hash(pipeline_path),
        "exercise": exercise or "default",
        "derived_from": _source_label(provenance),
        "effects": confirm_against_trace(declared, traces),
    }


def precheck_effects(
    inventory_effects: list[dict[str, Any]], variant_traces: list[dict[str, Any]],
    scope_nodes: list[str] | None = None,
) -> dict[str, Any]:
    """Deterministic present/missing/extra starting line for the blind evaluation.

    A confirmed effect is present when its evidence pointer is observed in every
    variant run trace. ``scope_nodes`` restricts the check to effects owned by those
    nodes (a harnessed measurement ran only a node subset); extras are then not
    reported, since the subset trace cannot show what the whole target would add.
    """
    per_run = [_observations(trace) for trace in variant_traces]
    statuses: list[dict[str, str]] = []
    known_ids: set[str] = set()
    for effect in inventory_effects:
        known_ids.add(effect["id"])
        if not effect.get("confirmed"):
            continue
        if scope_nodes is not None and effect["node"] not in scope_nodes:
            continue
        lookup = effect["id"]
        if effect["kind"] == "file_written" and effect["key"] == "*":
            lookup = lookup.replace(f":{effect['node']}:", ":*:", 1)
        present = bool(per_run) and all(lookup in observed for observed in per_run)
        statuses.append({"id": effect["id"], "status": "present" if present else "missing"})
    extras: list[str] = []
    if scope_nodes is None:
        extras = sorted(
            {identifier for observed in per_run for identifier, seen in observed.items()
             if identifier not in known_ids and not (seen["kind"] == "file_written" and seen["node"] == "*")}
        )
    return {
        "effects": statuses,
        "missing": [item["id"] for item in statuses if item["status"] == "missing"],
        "extra": extras,
    }
