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

"""The result a state probe prints, and the schema it is checked against (REQ-PIPELINE-136 AC-004).

A probe is a pack script. It prints one JSON document that says, for the nodes of
its pipeline, which are `done` (with the outputs that reconstruct them and at
least one item of evidence), `not_done` or `undecided`, and which artifacts
contradict each other. A node the probe does not list is `undecided`.

The versioned schema is a file the platform ships, so a probe author can read it.
"""

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any

import jsonschema

STATE_PROBE_RESULT_VERSION = 1
STATE_PROBE_RESULT_SCHEMA_PATH = (
    Path(__file__).parent / "templates" / "artalized" / "schemas" / "state-probe-result.schema.json"
)

NODE_DONE = "done"
NODE_NOT_DONE = "not_done"
NODE_UNDECIDED = "undecided"
NODE_STATES: tuple[str, ...] = (NODE_DONE, NODE_NOT_DONE, NODE_UNDECIDED)


class StateProbeResultError(ValueError):
    """The text a probe printed is not a result that satisfies the published schema."""


@dataclass(frozen=True)
class ProbeEvidence:
    """One item of evidence: its kind, where it is and, once the engine checked it, whether it held."""

    kind: str
    locator: str
    note: str | None = None
    verified: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        entry: dict[str, Any] = {"kind": self.kind, "locator": self.locator}
        if self.note is not None:
            entry["note"] = self.note
        if self.verified is not None:
            entry["verified"] = self.verified
        return entry


@dataclass(frozen=True)
class ProbeNodeState:
    state: str
    outputs: Mapping[str, Any] = field(default_factory=dict)
    evidence: tuple[ProbeEvidence, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        entry: dict[str, Any] = {"state": self.state}
        if self.state == NODE_DONE:
            entry["outputs"] = dict(self.outputs)
            entry["evidence"] = [item.to_dict() for item in self.evidence]
        return entry


@dataclass(frozen=True)
class ProbeContradiction:
    nodes: tuple[str, ...]
    statement: str

    def to_dict(self) -> dict[str, Any]:
        return {"nodes": list(self.nodes), "statement": self.statement}


@dataclass(frozen=True)
class StateProbeResult:
    nodes: Mapping[str, ProbeNodeState] = field(default_factory=dict)
    contradictions: tuple[ProbeContradiction, ...] = ()
    schema_version: int = STATE_PROBE_RESULT_VERSION

    def state_of(self, node_id: str) -> str:
        """Return the state of *node_id*; a node the probe does not list is `undecided`."""
        listed = self.nodes.get(node_id)
        return listed.state if listed is not None else NODE_UNDECIDED

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "nodes": {node: state.to_dict() for node, state in self.nodes.items()},
            "contradictions": [item.to_dict() for item in self.contradictions],
        }


@lru_cache(maxsize=1)
def state_probe_result_schema() -> dict[str, Any]:
    """Return the published JSON Schema a probe result is checked against."""
    return json.loads(STATE_PROBE_RESULT_SCHEMA_PATH.read_text(encoding="utf-8"))


def parse_state_probe_result_document(document: Any) -> StateProbeResult:
    """Check *document* against the published schema and return the typed result."""
    validator = jsonschema.Draft7Validator(state_probe_result_schema())
    problems = sorted(validator.iter_errors(document), key=lambda error: list(error.absolute_path))
    if problems:
        first = problems[0]
        where = "/".join(str(part) for part in first.absolute_path) or "(document)"
        raise StateProbeResultError(f"state probe result invalid at {where}: {first.message}")
    nodes = {
        node_id: ProbeNodeState(
            state=body["state"],
            outputs=dict(body.get("outputs") or {}),
            evidence=tuple(
                ProbeEvidence(kind=item["kind"], locator=item["locator"], note=item.get("note"))
                for item in body.get("evidence") or ()
            ),
        )
        for node_id, body in document["nodes"].items()
    }
    contradictions = tuple(
        ProbeContradiction(nodes=tuple(item["nodes"]), statement=item["statement"])
        for item in document.get("contradictions") or ()
    )
    return StateProbeResult(nodes=nodes, contradictions=contradictions)


def parse_state_probe_result(text: str) -> StateProbeResult:
    """Parse the text a probe printed into a validated result."""
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        raise StateProbeResultError(f"state probe result is not JSON: {exc}") from exc
    return parse_state_probe_result_document(document)
