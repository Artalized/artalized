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

"""Decision engine for the pipeline improver: keep/revert verdicts, stop
conditions and the final Markdown report.

Operates on the plain measurement dicts task 04's ``measure_variant``
produces (never on a live run), so every threshold here is covered by fast,
deterministic unit tests instead of by an engine subprocess. ``decide`` and
``next_state`` are pure functions; the module also exposes a ``__main__``
CLI so the pipeline's script nodes can call it exactly as they call every
other improver script.
"""

from __future__ import annotations

import argparse
import difflib
import json
import statistics
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline-edit-common" / "scripts"))

import improver_budget  # noqa: E402
import improver_rule_guard  # noqa: E402
from pipeline_edit_common import (
    unified_diff_text,  # noqa: E402,F401  (re-export for existing callers)
)
from run_medians import tokens_median, wall_clock_median  # noqa: E402

_SIMULATED_USER_KEY = "__simulated_user__"
_GUARDED_MEDIANS = {"tokens": tokens_median, "wall_clock": wall_clock_median}

# Wide enough that no string value is re-wrapped when a document is re-serialized.
_SEMANTIC_DUMP_WIDTH = 1_000_000


def semantic_diff_text(
    before_path: str | Path, after_path: str | Path, fromfile: str = "target", tofile: str = "proposed"
) -> str:
    """A unified diff of two pipeline YAML files compared by content, not by formatting.

    A proposed edit is applied by loading the scratch YAML and writing it back, which drops
    comments and re-wraps long strings, so a raw text diff of a one-field edit against a generated
    pipeline runs to hundreds of lines. Both files are re-serialized the same way before they are
    compared, so only a changed value shows. A file that does not parse falls back to the raw text
    diff. The labels are fixed, so the diff carries no machine-specific path.
    """
    import yaml

    try:
        documents = [yaml.safe_load(Path(path).read_text(encoding="utf-8")) for path in (before_path, after_path)]
        normalized = [
            yaml.safe_dump(document, sort_keys=False, width=_SEMANTIC_DUMP_WIDTH, allow_unicode=True)
            for document in documents
        ]
    except yaml.YAMLError:
        return unified_diff_text(before_path, after_path, fromfile=fromfile, tofile=tofile)
    return "".join(
        difflib.unified_diff(
            normalized[0].splitlines(keepends=True), normalized[1].splitlines(keepends=True),
            fromfile=fromfile, tofile=tofile,
        )
    )

DEFAULT_REGRESSION_TOLERANCE = 0.10
# A wall-clock increase below this many seconds is scheduler/process-start noise,
# not a regression: on sub-second runs a relative tolerance alone reads jitter as one.
WALL_CLOCK_NOISE_FLOOR_SECONDS = 1.0

STOP_ITERATION_CAP = "iteration cap reached"
STOP_TOKEN_BUDGET = "token budget exhausted"
STOP_NO_KEEP = "2 consecutive iterations without a kept change"


@dataclass
class Verdict:
    """The outcome of comparing a before/after set of measurements."""

    verdict: str
    reason: str
    before_median: float | None
    after_median: float | None
    # Non-targeted metric -> {"before", "after", "within"}; empty for old verdict files.
    guards: dict[str, Any] = field(default_factory=dict)


@dataclass
class LoopState:
    """The improver session's running iteration/budget counters."""

    iteration: int
    cap: int
    budget: float | None
    spent: float
    consecutive_no_keep: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LoopState":
        return cls(
            iteration=int(data.get("iteration", 0)),
            cap=int(data["cap"]),
            budget=data.get("budget"),
            spent=float(data.get("spent", 0)),
            consecutive_no_keep=int(data.get("consecutive_no_keep", 0)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "iteration": self.iteration,
            "cap": self.cap,
            "budget": self.budget,
            "spent": self.spent,
            "consecutive_no_keep": self.consecutive_no_keep,
        }


def is_known_reverted(signature: str, reverted_signatures: set[str]) -> bool:
    """True when this exact hypothesis was already reverted in an earlier session."""
    return signature in reverted_signatures


def _target_usage_total(measurement: dict[str, Any]) -> int:
    """Sum non-null usage across target nodes only, excluding the simulated user."""
    per_node = measurement.get("metrics", {}).get("per_node", {})
    total = 0
    for node_id, usage in per_node.items():
        if node_id == _SIMULATED_USER_KEY:
            continue
        for key in (
            "usage_input_tokens",
            "usage_output_tokens",
            "usage_cache_creation_tokens",
            "usage_cache_read_tokens",
            "usage_thinking_tokens",
        ):
            value = usage.get(key) if isinstance(usage, dict) else None
            if value is not None:
                total += value
    return total


def targeted_metric(category: str) -> str | None:
    """The cross-category metric a category targets: tokens, wall_clock or None.

    ``determinism``, ``rulebook`` and ``fix`` keep their own primary metric and
    target neither.
    """
    return {"cost": "tokens", "speed": "wall_clock", "offload": "tokens"}.get(category)


def guard_regressions(
    category: str,
    before_runs: list[dict[str, Any]],
    after_runs: list[dict[str, Any]],
    tolerance: float,
) -> dict[str, dict[str, Any]]:
    """Before/after medians for every non-targeted metric of {tokens, wall_clock}.

    ``fix`` has no cross-category metric to protect (a repair may legitimately
    cost more than the failing run it replaces), so it guards nothing. A metric
    with no median on either side is skipped.
    """
    if category == "fix":
        return {}
    guards: dict[str, dict[str, Any]] = {}
    for metric, median_of in _GUARDED_MEDIANS.items():
        if metric == targeted_metric(category):
            continue
        before, after = median_of(before_runs), median_of(after_runs)
        if before is None or after is None:
            continue
        noise_floor = WALL_CLOCK_NOISE_FLOOR_SECONDS if metric == "wall_clock" else 0.0
        within = after <= before * (1 + tolerance) or after - before <= noise_floor
        guards[metric] = {"before": before, "after": after, "within": within}
    return guards


def guards_text(guards: dict[str, dict[str, Any]], tolerance: float) -> str:
    return "; ".join(
        f"{metric} {guard['before']} -> {guard['after']} "
        f"{'within' if guard['within'] else 'exceeds'} {tolerance:.0%} tolerance"
        for metric, guard in guards.items()
    )


_USAGE_COLUMNS = (
    "usage_input_tokens",
    "usage_output_tokens",
    "usage_cache_creation_tokens",
    "usage_cache_read_tokens",
    "usage_thinking_tokens",
)


def node_tokens_median(runs: list[dict[str, Any]], nodes: list[str]) -> float:
    """Median over runs of the summed usage columns of the given nodes."""
    totals = []
    for run in runs:
        per_node = run.get("metrics", {}).get("per_node", {})
        total = 0
        for node in nodes:
            usage = per_node.get(node)
            for column in _USAGE_COLUMNS:
                value = usage.get(column) if isinstance(usage, dict) else None
                if value is not None:
                    total += value
        totals.append(total)
    return statistics.median(totals)


def node_tool_calls_median(runs: list[dict[str, Any]], nodes: list[str]) -> float | None:
    """Median over runs of the summed recorded tool calls; None when a node that ran lacks a count.

    A node without any usage in a run was skipped there, so it called no tool.
    """
    totals = []
    for run in runs:
        per_node = run.get("metrics", {}).get("per_node", {})
        total = 0
        for node in nodes:
            usage = per_node.get(node) or {}
            count = usage.get("tool_calls")
            has_run = any(usage.get(column) is not None for column in _USAGE_COLUMNS)
            if count is None and has_run:
                return None
            total += count or 0
        totals.append(total)
    return statistics.median(totals) if totals else None


def metric_for(category: str, runs: list[dict[str, Any]], nodes: list[str] | None = None) -> float:
    """The single comparison figure for ``category`` across a set of run measurements."""
    if category == "offload":
        if not nodes:
            raise ValueError("offload needs the offloaded node ids")
        return node_tokens_median(runs, nodes)

    if category == "speed":
        median_seconds = wall_clock_median(runs)
        if median_seconds is None:
            raise ValueError("speed needs wall_clock_seconds on the measured runs")
        return median_seconds

    if category == "cost":
        # A mock exercise measured beside a real one reports neither cost nor tokens
        # (the opt-in measures both), so such runs carry no figure and are left out.
        reporting = [
            run for run in runs
            if run["metrics"].get("cost") is not None or run["metrics"].get("total_tokens") is not None
        ]
        if not reporting:
            raise ValueError("cost needs reported cost or total_tokens on the measured runs")
        costs = [run["metrics"].get("cost") for run in reporting]
        if all(cost is not None for cost in costs):
            return statistics.median(costs)
        tokens = [run["metrics"].get("total_tokens") for run in reporting]
        return statistics.median(token_count for token_count in tokens if token_count is not None)

    if category == "determinism":
        agent_totals = [_target_usage_total(run) for run in runs]
        median_tokens = statistics.median(agent_totals)
        # Tie-break by agent_node_count so a change that drops an agent node
        # in favour of a script node reads as an improvement even at equal
        # token totals (e.g. both zero).
        counts = [run["metrics"].get("agent_node_count", 0) for run in runs]
        return median_tokens + statistics.median(counts) / 1_000_000.0

    if category == "rulebook":
        return statistics.median(run["metrics"].get("rulebook_violations", 0) for run in runs)

    if category == "fix":
        return float(sum(1 for run in runs if run.get("passed")))

    raise ValueError(f"unknown decision category: {category!r}")


def _better(category: str, before: float, after: float) -> bool:
    """Whether ``after`` is a strict improvement over ``before`` for ``category``."""
    if category == "fix":
        return after > before
    return after < before


def _decide_offload(
    before_runs: list[dict[str, Any]],
    after_runs: list[dict[str, Any]],
    nodes: list[str],
    missing_effects: list[str],
    guards: dict[str, dict[str, Any]],
    tolerance: float,
) -> Verdict:
    """Keep an offload only when every effect survives and tool calls and tokens both fall.

    An agent node that called no tool before has no call to lose; then the tokens decide.
    """
    if not nodes:
        return Verdict("reverted", "the pipeline has no agent node to take work from", None, None, guards)
    before_tokens = metric_for("offload", before_runs, nodes)
    after_tokens = metric_for("offload", after_runs, nodes)
    if missing_effects:
        return Verdict(
            "reverted", f"offload dropped behaviour inventory effects: {', '.join(missing_effects)}",
            before_tokens, after_tokens, guards,
        )
    before_calls = node_tool_calls_median(before_runs, nodes)
    after_calls = node_tool_calls_median(after_runs, nodes)
    if before_calls is None or after_calls is None:
        return Verdict(
            "reverted", "tool-call count not recorded on both sides; offload cannot be judged",
            before_tokens, after_tokens, guards,
        )
    guards = dict(guards)
    calls_improved = after_calls < before_calls or before_calls == after_calls == 0
    guards["tool_calls"] = {"before": before_calls, "after": after_calls, "within": calls_improved}
    names = ", ".join(nodes)
    if not calls_improved:
        return Verdict(
            "reverted", f"median tool calls of {names} did not fall ({before_calls} -> {after_calls})",
            before_tokens, after_tokens, guards,
        )
    if not after_tokens < before_tokens:
        return Verdict(
            "reverted", f"median tokens of {names} did not fall ({before_tokens} -> {after_tokens})",
            before_tokens, after_tokens, guards,
        )
    regressed = {m: g for m, g in guards.items() if m != "tool_calls" and not g["within"]}
    reason = (
        f"median tool calls of {names} {'fell' if after_calls < before_calls else 'stayed'} "
        f"({before_calls} -> {after_calls}); "
        f"median tokens fell ({before_tokens} -> {after_tokens})"
    )
    text = guards_text({m: g for m, g in guards.items() if m != "tool_calls"}, tolerance)
    if text:
        reason += f"; {text}"
    if regressed:
        return Verdict("reverted", f"{reason}; {', '.join(regressed)} regressed", before_tokens, after_tokens, guards)
    return Verdict("kept", reason, before_tokens, after_tokens, guards)


def rule_guard_verdict(after_runs: list[dict[str, Any]]) -> Verdict | None:
    """A reverted verdict when any run carries an R9 violation, whatever the category."""
    violations = [
        violation
        for run in after_runs
        for violation in (run.get("metrics") or {}).get("rule_guard_violations") or []
    ]
    if not violations:
        return None
    return Verdict("reverted", improver_rule_guard.violation_reason(violations), None, None)


def decide(
    category: str,
    before_runs: list[dict[str, Any]],
    after_runs: list[dict[str, Any]],
    signature: str,
    reverted_signatures: set[str],
    tolerance: float = DEFAULT_REGRESSION_TOLERANCE,
    offloaded_nodes: list[str] | None = None,
    missing_effects: list[str] | None = None,
) -> Verdict:
    """Compare a hypothesis's before/after measurements and return a Verdict.

    Kept only when every run passed, the category's primary metric strictly
    improves, and no non-targeted metric of {tokens, wall_clock} regresses by
    more than ``tolerance`` (a fraction of the previous kept variant's median).
    """
    if is_known_reverted(signature, reverted_signatures):
        return Verdict("reverted", "already reverted in an earlier session", None, None)

    total = len(after_runs)
    failing = sum(1 for run in after_runs if not run.get("passed"))
    guard_verdict = rule_guard_verdict(after_runs)
    if failing:
        # A dropped rule is the root cause a failing exercise check merely surfaces,
        # so the verdict reason names the rule first.
        checks_reason = f"checks failed on {failing} of {total} runs"
        reason = f"{guard_verdict.reason}; {checks_reason}" if guard_verdict is not None else checks_reason
        return Verdict("reverted", reason, None, None)

    if guard_verdict is not None:
        return guard_verdict

    guards = guard_regressions(category, before_runs, after_runs, tolerance)

    if category == "fix":
        # All N runs already passed (checked above); a fix hypothesis needs
        # nothing further to justify keeping it.
        return Verdict("kept", f"all {total} runs passed", float(total), float(total), guards)

    if category == "offload":
        return _decide_offload(
            before_runs, after_runs, offloaded_nodes or [], missing_effects or [], guards, tolerance
        )

    if category == "speed" and (wall_clock_median(before_runs) is None or wall_clock_median(after_runs) is None):
        return Verdict("reverted", "wall-clock time was not recorded on both sides; speed cannot be judged", None, None, guards)

    before_median = metric_for(category, before_runs)
    after_median = metric_for(category, after_runs)
    targeted = "cost" if category == "cost" else (targeted_metric(category) or category)

    if not _better(category, before_median, after_median):
        return Verdict(
            "reverted",
            f"median {targeted} did not improve ({before_median} -> {after_median})",
            before_median, after_median, guards,
        )

    regressed = {metric: guard for metric, guard in guards.items() if not guard["within"]}
    reason = f"median {targeted} improved ({before_median} -> {after_median})"
    if guards:
        reason += f"; {guards_text(guards, tolerance)}"
    if regressed:
        return Verdict("reverted", f"{reason}; {', '.join(regressed)} regressed", before_median, after_median, guards)
    return Verdict("kept", reason, before_median, after_median, guards)


def next_state(state: LoopState, verdict: Verdict, tokens_spent: float) -> tuple[bool, str | None]:
    """Advance the loop's counters and decide whether the session continues."""
    state.iteration += 1
    state.spent += tokens_spent

    if verdict.verdict == "kept":
        state.consecutive_no_keep = 0
    else:
        state.consecutive_no_keep += 1

    if state.iteration >= state.cap:
        return False, STOP_ITERATION_CAP
    if state.budget is not None and state.spent >= state.budget:
        return False, STOP_TOKEN_BUDGET
    if state.consecutive_no_keep >= 2:
        return False, STOP_NO_KEEP
    return True, None


def session_spend(ledger: list[dict[str, Any]]) -> dict[str, Any]:
    """Total provider-reported tokens across ledger entries, plus run and failed/reverted counts."""
    tokens = sum(entry.get("tokens") or 0 for entry in ledger)
    runs = [entry for entry in ledger if entry.get("kind") not in ("propose", "evaluate")]
    failed = [
        entry for entry in runs
        if entry.get("verdict") in ("reverted", "failed") or entry.get("passed") is False
    ]
    return {"tokens": tokens, "runs": len(runs), "failed": len(failed)}


def _provenance_lines(session: dict[str, Any]) -> list[str]:
    baseline_path = session.get("baseline_path")
    if not baseline_path or not Path(baseline_path).is_file():
        return []
    runs = json.loads(Path(baseline_path).read_text(encoding="utf-8"))
    provenance = (runs[0].get("provenance") if runs else None) or {}
    if not provenance:
        return ["## Provenance", "", "not recorded (baseline predates provenance)", ""]
    lines = ["## Provenance", ""]
    for key, value in provenance.items():
        lines.append(f"- {key}: {value}")
    lines.append("")
    return lines


def _apply_route_lines(session: dict[str, Any]) -> list[str]:
    """How approval will be applied, for a pack target (the session carries ``apply_route``)."""
    route = session.get("apply_route")
    if not route:
        return []
    return ["## Applying approval", "", route, ""]


def _usage_lines(usage_analysis: dict[str, Any]) -> list[str]:
    lines = ["## Offered vs used context", ""]
    if not usage_analysis:
        return lines + ["no agent node usage recorded", ""]
    for node_key in sorted(usage_analysis):
        node = usage_analysis[node_key]
        totals = node.get("offered_totals") or {}
        remove_list = node.get("remove_list")
        administration = node.get("administration") or {}
        counts = administration.get("counts") or {}
        evidence = administration.get("evidence") or {}
        lines.append(f"### {node_key}")
        lines.append("")
        lines.append(
            "- offered totals: " + ", ".join(f"{key}={value}" for key, value in totals.items())
        )
        lines.append(
            "- remove list: "
            + (", ".join(remove_list) if remove_list else "none" if remove_list is not None
               else "unknown (backend reported nothing)")
        )
        if not counts:
            lines.append("- administration list: none")
        for category in sorted(counts):
            lines.append(f"- administration {category}: {counts[category]} call(s)")
            for item in (evidence.get(category) or [])[:1]:
                lines.append(f"  - evidence: {json.dumps(item, sort_keys=True)}")
        lines.append("")
    return lines


def _overlap_text(evaluation: dict[str, Any] | None) -> str:
    overlap = (evaluation or {}).get("overlap") or {}
    mean = overlap.get("mean")
    if mean is None:
        return "n/a"
    parts = [f"{key}={value:.2f}" for key, value in overlap.items() if key != "mean" and value is not None]
    return f"{mean:.2f}" + (f" ({', '.join(parts)})" if parts else "")


def _evaluation_text(evaluation: dict[str, Any] | None) -> str:
    if not evaluation:
        return "n/a"
    return f"{evaluation.get('overall')} / {evaluation.get('high_level')}"


def _skipped_exercise_lines(session: dict[str, Any]) -> list[str]:
    """A short section naming exercises not measured because their profile is not the mock binding."""
    skipped = session.get("skipped_exercises") or []
    if not skipped:
        return []
    lines = ["## Skipped exercises", ""]
    for entry in skipped:
        lines.append(f"- {entry.get('name')} (binding_profile: {entry.get('binding_profile')}): {entry.get('reason', '')}")
    lines.append("")
    return lines


def _opted_in_exercise_lines(session: dict[str, Any]) -> list[str]:
    """One line stating which non-mock exercises ran under the operator opt-in on a mock-declared target."""
    opted_in = session.get("opted_in_exercises") or []
    if not opted_in:
        return []
    return [
        "Non-mock exercises were measured under the operator opt-in "
        f"(measure_non_mock_exercises): {', '.join(opted_in)}",
        "",
    ]


def _token_figure(value: float | None) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _budget_lines(session: dict[str, Any]) -> list[str]:
    """Budget, spend, overshoot, unbounded steps and any budget stop; empty for a legacy session."""
    budget = session.get("token_budget")
    if budget is None:
        return []
    ledger = session.get("attempt_ledger", [])
    source = session.get("budget_source") or "unknown"
    derivation = session.get("budget_derivation")
    source_text = f"{source}: {derivation}" if source == improver_budget.SOURCE_DERIVED and derivation else source
    lines = [
        f"Token budget: {_token_figure(budget)} tokens ({source_text}); "
        f"actual spend: {_token_figure(improver_budget.ledger_spend(ledger))} tokens"
    ]
    overshoot = improver_budget.find_overshoot(ledger, budget)
    if overshoot:
        lines.append(
            f"Overshoot: {_token_figure(overshoot['amount'])} tokens over budget, "
            f"crossed by {overshoot['kind']} (iteration {overshoot['iteration']})"
        )
    else:
        lines.append("Overshoot: none")
    unbounded = session.get("unbounded_steps") or []
    if unbounded:
        steps = ", ".join(f"{step['kind']} (iteration {step['iteration']})" for step in unbounded)
        lines.append(
            f"Unbounded steps: {steps} -- no prior measurement of the same step existed, "
            "so these ran without a projected cap"
        )
    else:
        lines.append("Unbounded steps: none")
    if session.get("target_not_measured"):
        lines.append(f"Unmodified target not measured: {session['target_not_measured']}")
    refusal = session.get("budget_refusal")
    if refusal:
        lines.append(f"Budget stop: {improver_budget.refusal_reason(refusal)}")
        after_stop = [entry for entry in ledger[refusal.get("ledger_index", len(ledger)):] if entry.get("tokens")]
        if after_stop:
            charges = ", ".join(f"{entry['kind']} {_token_figure(entry['tokens'])} tokens" for entry in after_stop)
            lines.append(f"Spend after the budget stop: {charges}")
    return lines


def render_report(
    findings_doc: dict[str, Any],
    content_hash: str,
    session: dict[str, Any],
    stop_reason: str,
    cumulative_diff: str,
) -> str:
    """Render the closing Markdown report for a completed improver session."""
    lines: list[str] = [f"Stop reason: {stop_reason}", ""]

    lines.append(
        "| Iteration | Category | Summary | Before median | After median | "
        "Tokens median (before -> after) | Wall-clock median (before -> after) | Overlap | Evaluation "
        "| Verdict | Reason |"
    )
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    hypotheses = session.get("hypotheses", [])
    for entry in hypotheses:
        lines.append(
            "| {iteration} | {category} | {summary} | {before} | {after} | {tokens} | {wall} "
            "| {overlap} | {evaluation} | {verdict} | {reason} |".format(
                overlap=_overlap_text(entry.get("evaluation")),
                evaluation=_evaluation_text(entry.get("evaluation")),
                tokens=entry.get("tokens_median", "n/a"),
                wall=entry.get("wall_clock_median", "n/a"),
                iteration=entry.get("iteration"),
                category=entry.get("category"),
                summary=entry.get("summary", ""),
                before=entry.get("before_median"),
                after=entry.get("after_median"),
                verdict=entry.get("verdict"),
                reason=entry.get("reason", ""),
            )
        )

    lines.append("")
    # One before/after line per category that produced a figure -- a single
    # scalar pair mixed medians across categories, e.g. printing a `cost`
    # baseline next to a later `rulebook` violation count as if they were
    # the same metric (bug-020).
    baseline_medians = session.get("baseline_medians", {})
    final_medians = session.get("final_medians", {})
    for category in sorted(set(baseline_medians) | set(final_medians)):
        lines.append(
            f"{category} median -- baseline: {baseline_medians.get(category)}, "
            f"final: {final_medians.get(category)}"
        )
    for label in ("tokens", "wall_clock"):
        baseline_value = session.get("baseline_cross_medians", {}).get(label)
        final_value = session.get("final_cross_medians", {}).get(label, baseline_value)
        lines.append(f"{label} median -- baseline: {baseline_value}, final: {final_value}")
    ledger = session.get("attempt_ledger", [])
    spend = session_spend(ledger)
    lines.append(
        f"Session spend: {spend['tokens']} tokens across {spend['runs']} live runs "
        f"({spend['failed']} failed/reverted)"
    )
    evaluate_tokens = sum(e.get("tokens") or 0 for e in ledger if e.get("kind") == "evaluate")
    propose_tokens = sum(e.get("tokens") or 0 for e in ledger if e.get("kind") == "propose")
    uncharged = session.get("uncharged_spend", [])
    evaluate_text = "not charged" if "evaluate" in uncharged else f"{evaluate_tokens} tokens"
    propose_text = "not charged" if "propose" in uncharged else f"{propose_tokens} tokens"
    lines.append(
        f"Session spend breakdown: evaluate {evaluate_text}, propose {propose_text} "
        "(evaluation is never part of the before/after medians)"
    )
    if uncharged:
        lines.append(
            f"Not charged: {', '.join(sorted(uncharged))} -- the engine does not hand a script node the "
            "state database, so those agent nodes' own usage is outside the session spend and the token budget"
        )
    lines.extend(_budget_lines(session))
    lines.append("")
    lines.extend(_skipped_exercise_lines(session))
    lines.extend(_opted_in_exercise_lines(session))
    lines.extend(_usage_lines(session.get("usage_analysis") or {}))
    lines.extend(_provenance_lines(session))
    lines.extend(_apply_route_lines(session))
    lines.append("## Cumulative diff")
    lines.append("")
    lines.append("```diff")
    lines.append(cumulative_diff)
    lines.append("```")
    return "\n".join(lines)


def _load_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _save_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Pipeline improver decision engine")
    subparsers = parser.add_subparsers(dest="command", required=True)

    decide_parser = subparsers.add_parser("decide")
    decide_parser.add_argument("--category", required=True)
    decide_parser.add_argument("--before", required=True, help="JSON file of before-run measurements")
    decide_parser.add_argument("--after", required=True, help="JSON file of after-run measurements")
    decide_parser.add_argument("--signature", required=True)
    decide_parser.add_argument("--reverted-signatures", required=True, help="JSON file: list of signatures")
    decide_parser.add_argument(
        "--tolerance", type=float, default=DEFAULT_REGRESSION_TOLERANCE,
        help="Allowed fractional regression of a non-targeted metric",
    )
    decide_parser.add_argument("--offloaded-nodes", default="", help="Comma list of offloaded agent node ids")
    decide_parser.add_argument("--missing-effects", help="JSON file: list of missing behaviour inventory effect ids")
    decide_parser.add_argument("--out", required=True)

    advance_parser = subparsers.add_parser("advance")
    advance_parser.add_argument("--state", required=True)
    advance_parser.add_argument("--verdict", required=True, help="JSON file written by 'decide'")
    advance_parser.add_argument("--tokens-spent", required=True, type=float)
    advance_parser.add_argument("--out", required=True)

    report_parser = subparsers.add_parser("report")
    report_parser.add_argument("--findings", required=True)
    report_parser.add_argument("--content-hash", required=True)
    report_parser.add_argument("--session", required=True)
    report_parser.add_argument("--stop-reason", required=True)
    report_parser.add_argument("--diff", required=True, help="Path to a pre-rendered diff text file")
    report_parser.add_argument("--out", required=True)

    args = parser.parse_args(argv)

    if args.command == "decide":
        before_runs = json.loads(Path(args.before).read_text(encoding="utf-8"))
        after_runs = json.loads(Path(args.after).read_text(encoding="utf-8"))
        reverted = set(json.loads(Path(args.reverted_signatures).read_text(encoding="utf-8")))
        offloaded = [node for node in args.offloaded_nodes.split(",") if node]
        missing = json.loads(Path(args.missing_effects).read_text(encoding="utf-8")) if args.missing_effects else []
        verdict = decide(
            args.category, before_runs, after_runs, args.signature, reverted, args.tolerance,
            offloaded_nodes=offloaded, missing_effects=missing,
        )
        _save_json(Path(args.out), asdict(verdict))
        print(verdict.verdict)
        return 0

    if args.command == "advance":
        state = LoopState.from_dict(_load_json(Path(args.state)))
        verdict_data = _load_json(Path(args.verdict))
        verdict = Verdict(**verdict_data)
        continue_loop, stop_reason = next_state(state, verdict, args.tokens_spent)
        _save_json(Path(args.state), state.to_dict())
        _save_json(
            Path(args.out),
            {"continue": continue_loop, "stop_reason": stop_reason, "state": state.to_dict()},
        )
        print("continue" if continue_loop else "stop")
        return 0

    if args.command == "report":
        findings_doc = _load_json(Path(args.findings))
        session = _load_json(Path(args.session))
        diff_text = Path(args.diff).read_text(encoding="utf-8")
        report = render_report(findings_doc, args.content_hash, session, args.stop_reason, diff_text)
        Path(args.out).write_text(report, encoding="utf-8")
        print(report.splitlines()[0])
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
