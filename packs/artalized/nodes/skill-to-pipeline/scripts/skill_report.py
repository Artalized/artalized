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

"""The skill-to-pipeline closing report, rendered once from the improver's findings file.

Every figure comes from the findings file's measured runs (the engine's per-node token accounting
and run wall-clock): the baseline's from the improver's baseline record, the vetted pipeline's from
the measurement of exactly the pipeline file on disk. A side the improver did not measure is
reported as such, with the improver's stop reason and no cost verdict. Nothing is measured, read
from a transcript or re-run here.
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline-edit-common" / "scripts"))

import improver_findings as findings_mod  # noqa: E402
import pipeline_edit_common as edit_common_mod  # noqa: E402
import run_medians as medians_mod  # noqa: E402
import skill_baseline as baseline_mod  # noqa: E402

_REACH_NODE_TYPES = ("pipeline", "fan-out", "merge", "watch", "agent_router")


_NOT_MEASURED = "not measured"


def _nodes(pipeline_document: dict[str, Any]) -> dict[str, dict[str, Any]]:
    nodes = pipeline_document.get("pipeline", {}).get("nodes") or {}
    return {node_id: node for node_id, node in nodes.items() if isinstance(node, dict)}


def cost_backing(pipeline_document: dict[str, Any]) -> dict[str, list[str]]:
    """The node ids that back each item an extra cost can buy: supervision, determinism, reach.

    One node can back several items: an interactive script is both supervised and deterministic.
    """
    backing: dict[str, list[str]] = {"supervision": [], "determinism": [], "reach": []}
    for node_id, node in _nodes(pipeline_document).items():
        node_type = node.get("type")
        if edit_common_mod.is_supervision_node(node):
            backing["supervision"].append(node_id)
        if node_type == "script":
            backing["determinism"].append(node_id)
        if node_type in _REACH_NODE_TYPES:
            backing["reach"].append(node_id)
    return backing


def _exercise_summary(runs: list[dict[str, Any]] | None) -> list[str]:
    if runs is None:
        return [_NOT_MEASURED]
    by_exercise: dict[str, list[dict[str, Any]]] = {}
    for run in runs:
        by_exercise.setdefault(run.get("exercise") or "(unnamed)", []).append(run)
    lines = []
    for name in sorted(by_exercise):
        group = by_exercise[name]
        failed = sorted({check for run in group for check in run.get("failed_checks", [])})
        detail = f"; failed checks: {', '.join(failed)}" if failed else ""
        lines.append(f"{name}: {sum(1 for run in group if run.get('passed'))}/{len(group)} runs passed{detail}")
    return lines


def _figure(runs: list[dict[str, Any]] | None, median: Callable[[list[dict[str, Any]]], float | None]) -> str:
    if runs is None:
        return _NOT_MEASURED
    value = median(runs)
    return "n/a" if value is None else f"{value:g}"


def _verdict(comparison: findings_mod.DeliveredComparison, pipeline_document: dict[str, Any]) -> str:
    sides = (("vetted pipeline", comparison.delivered_runs), ("skill baseline", comparison.baseline_runs))
    unmeasured = [name for name, runs in sides if runs is None]
    if unmeasured:
        target_reason = (
            f"The unmodified pipeline was not measured: {comparison.target_not_measured}. "
            if comparison.delivered_runs is None and comparison.target_not_measured else ""
        )
        return (
            f"Cost verdict: none is stated, because the {' and the '.join(unmeasured)} "
            f"{'was' if len(unmeasured) == 1 else 'were'} not measured. {target_reason}"
            f"The improver stopped with: {comparison.stop_reason}."
        )
    vetted_tokens = medians_mod.tokens_median(comparison.delivered_runs)
    baseline_tokens = medians_mod.tokens_median(comparison.baseline_runs)
    if vetted_tokens is None or baseline_tokens is None:
        return "Cost verdict: the measured runs reported no token figure for one side, so no cost comparison is stated."
    if vetted_tokens <= baseline_tokens:
        return "Cost verdict: the vetted pipeline's median tokens do not exceed the baseline's."
    backing = {item: ids for item, ids in cost_backing(pipeline_document).items() if ids}
    if not backing:
        return (
            "Cost verdict: the vetted pipeline does not earn its cost: its median tokens exceed the "
            "baseline's and no node provides supervision, determinism or reach."
        )
    lines = ["Cost verdict: the vetted pipeline costs more; the extra cost buys:"]
    lines += [f"- {item}: {', '.join(ids)}" for item, ids in backing.items()]
    return "\n".join(lines)


def _source_note(comparison: findings_mod.DeliveredComparison) -> str:
    note = "Baseline figures are the improver's baseline record."
    if comparison.delivered_runs is not None:
        note = f"Vetted pipeline figures are from {comparison.delivered_source}. {note}"
    if comparison.review == "rejected":
        note += " The improver's proposal was rejected at its review gate, so the pipeline is unchanged."
    return note


def _tier_note(baseline_tiers: Sequence[str], baseline_tier: str) -> list[str]:
    """What the baseline's tier stands for when the generated pipeline uses several models."""
    if len(baseline_tiers) < 2:
        return []
    note = (
        f"The generated pipeline's agent nodes use tiers {', '.join(baseline_tiers)}; "
        f"the baseline uses the highest, {baseline_tier}."
    )
    unranked = [tier for tier in baseline_tiers if tier not in baseline_mod.TIER_ORDER]
    if unranked:
        note += f" These cannot be ranked: {', '.join(unranked)}; the baseline may run on a lower tier than they do."
    return ["", note]


def render_report(
    pipeline_document: dict[str, Any],
    comparison: findings_mod.DeliveredComparison,
    baseline_tiers: Sequence[str] = (),
    baseline_tier: str = "",
) -> str:
    """The Markdown report comparing the vetted pipeline with the skill baseline."""
    vetted_runs, baseline_runs = comparison.delivered_runs, comparison.baseline_runs
    lines = [
        f"# Skill-to-pipeline report: {pipeline_document['pipeline']['id']}",
        "",
        "| Figure | Vetted pipeline | Skill baseline |",
        "| --- | --- | --- |",
        f"| Median tokens | {_figure(vetted_runs, medians_mod.tokens_median)} | "
        f"{_figure(baseline_runs, medians_mod.tokens_median)} |",
        f"| Median wall-clock seconds | {_figure(vetted_runs, medians_mod.wall_clock_median)} | "
        f"{_figure(baseline_runs, medians_mod.wall_clock_median)} |",
        "",
        _source_note(comparison),
        "",
        "## Exercise check results",
        "",
        "Vetted pipeline:",
        *[f"- {line}" for line in _exercise_summary(vetted_runs)],
        "",
        "Skill baseline:",
        *[f"- {line}" for line in _exercise_summary(baseline_runs)],
        "",
        _verdict(comparison, pipeline_document),
        *_tier_note(baseline_tiers, baseline_tier),
        "",
        f"Start the pipeline with: ai {pipeline_document['pipeline']['id']}",
    ]
    return "\n".join(lines) + "\n"
