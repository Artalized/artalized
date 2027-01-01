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

"""What the reader of an improver proposal decides on, in plain words, before the detailed report."""

from __future__ import annotations

import json
import statistics
from pathlib import Path
from typing import Any

import improver_decide as decide_mod

_NOT_MEASURED = "not measured"
#: How the skill-to-pipeline workflow names the pipeline that only runs the skill.
_SKILL_BASELINE_SUFFIX = "-skill-baseline"


def render_summary(session: dict[str, Any]) -> str:
    """The proposal: what was measured, what changes, and what approving does."""
    kept = [entry for entry in session.get("hypotheses", []) if entry.get("verdict") == "kept"]
    target_name = Path(session["target_path"]).stem
    lines = [f"# Proposal for {target_name}", "", *_measurement_table(session, bool(kept)), ""]
    if kept:
        lines += ["Proposed changes:", *[f"- {entry.get('summary', '')}" for entry in kept]]
        decision = (
            "Approve: the pipeline gets these changes. "
            "Reject: the pipeline stays as it is now."
        )
    else:
        lines.append("No change proved to be better, so the pipeline stays as it is now.")
        decision = "Approve to finish."
    if kept and _costs_less_with_more_tokens(session):
        lines += ["", "The changed pipeline uses more tokens, but those tokens cost less."]
    lines += ["", decision, "", "## Details of every round", ""]
    return "\n".join(lines)


def _measurement_table(session: dict[str, Any], has_changes: bool) -> list[str]:
    baseline_runs = _runs(session.get("baseline_path"))
    target_runs = _runs(session.get("target_runs_path"))
    baseline_pipeline = session.get("baseline_pipeline_path", session["target_path"])
    is_separate_baseline = baseline_pipeline != session["target_path"]
    rows: list[tuple[str, list[dict[str, Any]]]] = []
    if is_separate_baseline:
        baseline_name = Path(baseline_pipeline).stem
        is_skill = baseline_name.endswith(_SKILL_BASELINE_SUFFIX)
        label = "The skill" if is_skill else f"Compared with: {baseline_name}"
        rows.append((label, baseline_runs))
    rows.append(("The pipeline now", target_runs if is_separate_baseline else baseline_runs))
    if has_changes:
        rows.append(("With the proposed changes", _runs(session.get("current_reference_path"))))
    return [
        "| | Test runs passed | Median tokens | Median cost | Median time |",
        "| --- | --- | --- | --- | --- |",
        *[f"| {label} | {' | '.join(_figures(runs))} |" for label, runs in rows],
    ]


def _costs_less_with_more_tokens(session: dict[str, Any]) -> bool:
    before = _runs(session.get("target_runs_path") or session.get("baseline_path"))
    after = _runs(session.get("current_reference_path"))
    figures = [
        (decide_mod.tokens_median(runs), _median_cost(runs)) if runs else (None, None)
        for runs in (before, after)
    ]
    (tokens_before, cost_before), (tokens_after, cost_after) = figures
    is_measured = None not in (tokens_before, cost_before, tokens_after, cost_after)
    return is_measured and tokens_after > tokens_before and cost_after < cost_before


def _median_cost(runs: list[dict[str, Any]]) -> float | None:
    costs = [run.get("metrics", {}).get("cost") for run in runs]
    reported_costs = [cost for cost in costs if cost is not None]
    return statistics.median(reported_costs) if reported_costs else None


def _runs(path: str | None) -> list[dict[str, Any]]:
    if not path or not Path(path).is_file():
        return []
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _figures(runs: list[dict[str, Any]]) -> list[str]:
    if not runs:
        return [_NOT_MEASURED] * 4
    tokens = decide_mod.tokens_median(runs)
    seconds = decide_mod.wall_clock_median(runs)
    cost = _median_cost(runs)
    return [
        f"{sum(1 for run in runs if run.get('passed'))} of {len(runs)}",
        _NOT_MEASURED if tokens is None else f"{tokens:,.0f}",
        _NOT_MEASURED if cost is None else f"${cost:.4f}",
        _NOT_MEASURED if seconds is None else f"{seconds:.1f} s",
    ]
