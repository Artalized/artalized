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

"""Shared vocabulary of the audits of a pipeline (REQ-PIPELINE-107, REQ-PIPELINE-152).

- The scopes, verdicts, severities and origins of a verdict: the deep audit writes them, and
  so did the removed per-run audit whose recorded history stays readable.
- `AuditOption` and its parser, which read the option stored with a run of that history.
- The spend-cap contract of a deep-audit session item, which the engine enforces.
- The node-type classes the pipeline audit and the deep-audit plan distinguish.

Nothing here touches storage, so the engine can import it without pulling in the server.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

SCOPES = ("intent", "correctness", "efficiency", "fit", "robustness")
VERDICTS = ("pass", "finding", "unauditable", "cached")
SEVERITIES = ("info", "warn", "fail")

# Where a finding's cause sits: assistant base, workspace or framework context,
# projection or topology, or the engine (REQ-PIPELINE-107 AC-009).
ORIGINS = (
    "assistant_base",
    "workspace_or_framework_context",
    "projection_or_topology",
    "engine",
)

# An interactive agent is an agent node; a `pipeline` node only invokes another
# pipeline, whose own nodes are judged under their own identities.
AUDITED_AGENT_TYPES = frozenset({"agent"})
NOT_AUDITED_TYPES = frozenset({"pipeline"})

# The deep audit's run-level spend cap (REQ-PIPELINE-152): a deep-audit session item
# carries its estimated token cost under this key, and the engine skips a session the
# cap cannot admit with this reason.
SPEND_ESTIMATE_KEY = "estimate_tokens"
SPEND_CAP_SKIP_REASON = (
    "spend cap reached: the run's measured tokens plus this session's estimate exceed the cap"
)
SPEND_ESTIMATE_MISSING_REASON = (
    f"no spend estimate: the run has a spend cap and this session's item declares no "
    f"{SPEND_ESTIMATE_KEY}, so the cap cannot bound it"
)

__all__ = [
    "AUDITED_AGENT_TYPES",
    "NOT_AUDITED_TYPES",
    "ORIGINS",
    "SCOPES",
    "SEVERITIES",
    "SPEND_CAP_SKIP_REASON",
    "SPEND_ESTIMATE_KEY",
    "SPEND_ESTIMATE_MISSING_REASON",
    "VERDICTS",
    "AuditOption",
    "AuditOptionError",
    "is_deterministic",
    "parse_audit_option",
    "session_estimate",
]


class AuditOptionError(ValueError):
    """Raised when a run-level audit option is malformed."""


@dataclass(frozen=True)
class AuditOption:
    """The option stored with a run of the removed per-run audit.

    `scopes` are the scopes it evaluated and `agent_sample` the number of executions of
    one agent-node definition; `None` when the launch named none.
    """

    scopes: tuple[str, ...]
    agent_sample: int | None = None

    @classmethod
    def from_json(cls, text: str) -> AuditOption:
        """Parse a stored option; raises AuditOptionError on malformed text."""
        try:
            raw = json.loads(text)
        except (TypeError, ValueError) as error:
            raise AuditOptionError(f"audit option is not valid JSON ({error})") from error
        return parse_audit_option(raw)


def is_deterministic(node_type: str) -> bool:
    """Return True for a node type whose output the same definition and inputs should repeat.

    The pipeline audit reports executions of such a node that differ only in output as an
    inconsistency; an agent's output varies by nature. Everything that is neither an agent
    node nor a `pipeline` node counts as deterministic (script, agent_router, review, ...).
    """
    return node_type not in AUDITED_AGENT_TYPES and node_type not in NOT_AUDITED_TYPES


def session_estimate(item_text: str | None) -> int | None:
    """Return the estimated tokens a branch item declares, or None when it declares none.

    The item is the JSON text of a fan-out item; anything that is not a JSON object
    with a non-negative integer `estimate_tokens` carries no estimate.
    """
    estimate: int | None = None
    try:
        item = json.loads(item_text) if item_text else None
    except (TypeError, ValueError):
        item = None
    if isinstance(item, dict):
        value = item.get(SPEND_ESTIMATE_KEY)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            estimate = value
    return estimate


def parse_audit_option(value: object) -> AuditOption:
    """Validate a raw option into an AuditOption.

    Expects `{"scopes": [non-empty subset of SCOPES], "agent_sample": positive
    int | None}`. Duplicate scopes collapse, keeping their canonical order.

    Raises:
        AuditOptionError: any other shape, an unknown or empty scope list, or a
            non-positive or non-integer sample.
    """
    if not isinstance(value, dict):
        raise AuditOptionError("audit option must be an object")
    unknown_keys = sorted(set(value) - {"scopes", "agent_sample"})
    if unknown_keys:
        raise AuditOptionError(f"audit option has unknown keys: {', '.join(unknown_keys)}")
    scopes_raw = value.get("scopes")
    if not isinstance(scopes_raw, list) or not scopes_raw:
        raise AuditOptionError("audit option 'scopes' must be a non-empty list")
    unknown_scopes = sorted({str(scope) for scope in scopes_raw if scope not in SCOPES})
    if unknown_scopes:
        raise AuditOptionError(
            f"audit option has unknown scopes: {', '.join(unknown_scopes)} "
            f"(expected a subset of {', '.join(SCOPES)})"
        )
    scopes = tuple(scope for scope in SCOPES if scope in scopes_raw)
    sample = value.get("agent_sample")
    # bool is a subclass of int -- reject it so `true` is not read as 1.
    if sample is not None and (
        isinstance(sample, bool) or not isinstance(sample, int) or sample < 1
    ):
        raise AuditOptionError("audit option 'agent_sample' must be a positive integer")
    return AuditOption(scopes=scopes, agent_sample=sample)
