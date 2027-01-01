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

"""Fidelity report of a node replay (REQ-PIPELINE-108 AC-007).

One entry per snapshot part says whether the replay reproduced it exactly,
substituted something for it, or could not reproduce it. The report is stored
as JSON in `node_replay_comparisons.fidelity`.
"""

from dataclasses import dataclass, field, replace
from typing import Any

from artalized_pipeline.replay_snapshot import PART_ABSENT, ReplaySnapshot

EXACT = "exact"
SUBSTITUTED = "substituted"
NOT_REPRODUCED = "not_reproduced"

PART_RENDERED_PROMPT = "rendered_prompt"
PART_RESOLVED_INPUTS = "resolved_inputs"
PART_OFFERED_CONTEXT = "offered_context"
PART_SERVED_MODEL = "served_model"
PART_SESSION_TRANSCRIPT = "session_transcript"
PART_WORKSPACE = "workspace"
PART_EXTERNAL_RESPONSES = "external_responses"
PART_HITL_REPLIES = "hitl_replies"

FIDELITY_PARTS = (
    PART_RENDERED_PROMPT,
    PART_RESOLVED_INPUTS,
    PART_OFFERED_CONTEXT,
    PART_SERVED_MODEL,
    PART_SESSION_TRANSCRIPT,
    PART_WORKSPACE,
    PART_EXTERNAL_RESPONSES,
    PART_HITL_REPLIES,
)

ROUTE_RECORDED = "recorded"
ROUTE_MOCK = "mock"


@dataclass(frozen=True)
class FidelityEntry:
    """How faithfully one snapshot part was reproduced."""

    status: str
    detail: str

    def to_dict(self) -> dict[str, str]:
        return {"status": self.status, "detail": self.detail}


@dataclass(frozen=True)
class FidelityReport:
    """The fidelity entry of every snapshot part."""

    entries: dict[str, FidelityEntry] = field(default_factory=dict)

    def with_entry(self, part: str, status: str, detail: str) -> "FidelityReport":
        """Return a copy with *part* replaced."""
        return replace(self, entries={**self.entries, part: FidelityEntry(status, detail)})

    def with_hitl_diverged(self, asked: int, recorded: int) -> "FidelityReport":
        """Mark the HITL replies not reproduced after a sample asked for more than was recorded."""
        return self.with_entry(
            PART_HITL_REPLIES,
            NOT_REPRODUCED,
            f"sample asked {asked} question(s) but {recorded} reply(ies) were recorded (hitl_diverged)",
        )

    def to_dict(self) -> dict[str, Any]:
        """JSON-serialisable form: `{part: {"status": ..., "detail": ...}}`."""
        return {part: entry.to_dict() for part, entry in self.entries.items()}


def _model_entry(
    recorded_model: str | None, current_model: str | None, invokes_model: bool
) -> FidelityEntry:
    entry: FidelityEntry
    if not invokes_model:
        entry = FidelityEntry(EXACT, "node invokes no model")
    elif recorded_model is None:
        entry = FidelityEntry(NOT_REPRODUCED, "no served model was recorded for the execution")
    elif current_model is not None and current_model != recorded_model:
        entry = FidelityEntry(
            SUBSTITUTED,
            f"recorded served model '{recorded_model}'; the tier now resolves to '{current_model}'",
        )
    else:
        entry = FidelityEntry(EXACT, f"served model '{recorded_model}'")
    return entry


def _external_entry(route: str | None, recorded_count: int) -> FidelityEntry:
    entry: FidelityEntry
    if route == ROUTE_RECORDED:
        entry = FidelityEntry(EXACT, f"served from {recorded_count} recorded tool result(s)")
    elif route == ROUTE_MOCK:
        entry = FidelityEntry(
            SUBSTITUTED, "mock profile: tool calls are served by the mock workflow"
        )
    else:
        entry = FidelityEntry(EXACT, "node declares no external side effects")
    return entry


def initial_fidelity(
    snapshot: ReplaySnapshot,
    *,
    current_model: str | None,
    invokes_model: bool,
    external_route: str | None,
    recorded_result_count: int,
) -> FidelityReport:
    """Build the report a replay starts with, before any sample has run.

    `current_model` is the model id the node's tier resolves to now (`None`
    when it cannot be resolved or the node declares no tier). Parts a sample
    can still degrade (the HITL replies, the workspace when the environment
    substitutes it) are updated with `with_entry` / `with_hitl_diverged`.
    """
    session = snapshot.parts.get("session_transcript")
    served = snapshot.parts.get("served_model")
    entries = {
        PART_RENDERED_PROMPT: FidelityEntry(EXACT, "recorded prompt replayed verbatim"),
        PART_RESOLVED_INPUTS: FidelityEntry(EXACT, "recorded input values"),
        PART_OFFERED_CONTEXT: FidelityEntry(EXACT, "recorded tool, MCP and instruction identities"),
        PART_SERVED_MODEL: _model_entry(
            served.value if served is not None else None, current_model, invokes_model
        ),
        PART_SESSION_TRANSCRIPT: FidelityEntry(
            EXACT,
            "no session was resumed at node start"
            if session is None or session.state == PART_ABSENT
            else "session transcript as it stood at node start",
        ),
        PART_WORKSPACE: FidelityEntry(EXACT, "recorded commit with the recorded uncommitted diff"),
        PART_EXTERNAL_RESPONSES: _external_entry(external_route, recorded_result_count),
        PART_HITL_REPLIES: FidelityEntry(EXACT, "recorded replies served in order"),
    }
    return FidelityReport(entries)
