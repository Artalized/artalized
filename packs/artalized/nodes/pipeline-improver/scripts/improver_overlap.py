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

"""Deterministic overlap of legitimately-varying outputs (REQ-PLATFORM-061).

Informational only: overlap is evidence for the blind evaluation and a report
column, never a keep/revert input on its own.
"""

from __future__ import annotations

import json
import re
from typing import Any

_BULLET_MARKER = re.compile(r"^\s*(?:[-*]|\d+[.)])\s+")


def _normalize_text(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip().lower()


def normalize_items(text: str) -> set[str]:
    """One item per JSON list element, else one per non-empty line (bullet markers stripped)."""
    try:
        parsed = json.loads(text)
    except (json.JSONDecodeError, ValueError, TypeError):
        parsed = None
    if isinstance(parsed, list):
        raw_items = [
            json.dumps(element, sort_keys=True) if isinstance(element, (dict, list)) else str(element)
            for element in parsed
        ]
    else:
        raw_items = [_BULLET_MARKER.sub("", line) for line in str(text).splitlines()]
    return {item for item in (_normalize_text(raw) for raw in raw_items) if item}


def jaccard(before: set[str], after: set[str]) -> float:
    if not before and not after:
        return 1.0
    return len(before & after) / len(before | after)


def _union_items(runs: list[dict[str, Any]], node_id: str, key: str) -> set[str] | None:
    items: set[str] = set()
    for run in runs:
        trace = run.get("trace")
        if trace is None:
            return None
        value = (trace.get("declared_outputs", {}).get(node_id) or {}).get(key)
        if value is None:
            continue
        items |= normalize_items(value if isinstance(value, str) else json.dumps(value, sort_keys=True))
    return items


def output_overlap(
    baseline_runs: list[dict[str, Any]],
    variant_runs: list[dict[str, Any]],
    varying_keys: list[tuple[str, str]],
) -> dict[str, float | None]:
    """Jaccard per varying output over items unioned across runs, plus their mean."""
    result: dict[str, float | None] = {}
    for node_id, key in varying_keys:
        before = _union_items(baseline_runs, node_id, key)
        after = _union_items(variant_runs, node_id, key)
        result[f"{node_id}.{key}"] = None if before is None or after is None else jaccard(before, after)
    scored = [value for value in result.values() if value is not None]
    result["mean"] = sum(scored) / len(scored) if scored else None
    return result


def varying_output_keys(effects: list[dict[str, Any]]) -> list[tuple[str, str]]:
    """(node, key) of declared-output effects flagged ``varies`` or with differing baseline values."""
    keys: list[tuple[str, str]] = []
    for effect in effects:
        if effect.get("kind") != "declared_output":
            continue
        values = effect.get("baseline_values")
        differs = isinstance(values, list) and len({json.dumps(v, sort_keys=True) for v in values}) > 1
        if effect.get("varies") or differs:
            keys.append((effect["node"], effect["key"]))
    return keys
