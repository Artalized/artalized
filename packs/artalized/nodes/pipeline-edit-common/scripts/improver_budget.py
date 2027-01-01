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

"""Pre-step token budget projection for the pipeline improver.

A measured step (one call that starts exercise runs) is projected at the last measured cost of
the same step: the same ledger kind, under the same exercise selection hash and run count. The
step is refused before it starts when spend so far plus that projection would exceed the budget;
a step with no prior measurement is recorded as unbounded rather than presented as capped. No
run is ever aborted midway -- the only protection is not starting a step.

Pure stdlib, importable standalone like its sibling modules; it imports neither
``improver_decide`` nor ``improver_pipeline`` (``improver_decide`` imports this module).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

MEASURED_KINDS = ("baseline", "target", "hypothesis", "harness_before", "harness_after", "confirmation")
MOCK_DEFAULT_TOKEN_BUDGET = 200000.0
STOP_TOKEN_BUDGET_PROJECTED = "token budget would be exceeded by the next measured step"

SOURCE_OPERATOR = "operator"
SOURCE_MOCK_DEFAULT = "mock default"
SOURCE_DERIVED = "derived"

_SOURCE_SESSION_LEDGER = "session ledger"


@dataclass
class StepCost:
    kind: str
    tokens: float
    source: str


@dataclass
class BudgetCheck:
    kind: str
    iteration: int
    spent: float
    projected: float | None
    budget: float | None
    source: str | None

    @property
    def bounded(self) -> bool:
        return self.projected is not None

    @property
    def allowed(self) -> bool:
        if self.budget is None or self.projected is None:
            return True
        return self.spent + self.projected <= self.budget


def ledger_spend(ledger: list[dict[str, Any]]) -> float:
    """Sum of the provider-reported tokens across every ledger entry."""
    return sum(entry.get("tokens") or 0 for entry in ledger)


def _latest_group_tokens(ledger: list[dict[str, Any]], kind: str) -> float | None:
    """Token sum of the highest-iteration group of `kind` that was actually measured.

    Failed partial measurements are ignored, and a group whose entries all lack tokens
    counts as unmeasured.
    """
    groups: dict[int, float] = {}
    for entry in ledger:
        if entry.get("kind") != kind or entry.get("verdict") == "failed" or entry.get("tokens") is None:
            continue
        iteration = entry.get("iteration") or 0
        groups[iteration] = groups.get(iteration, 0) + entry["tokens"]
    return groups[max(groups)] if groups else None


def _iteration_totals(ledger: list[dict[str, Any]]) -> dict[int, float]:
    totals: dict[int, float] = {}
    for entry in ledger:
        iteration = entry.get("iteration") or 0
        if iteration >= 1 and entry.get("tokens") is not None:
            totals[iteration] = totals.get(iteration, 0) + entry["tokens"]
    return totals


def _matches_selection(record: dict[str, Any], session: dict[str, Any]) -> bool:
    exercises_hash = session.get("exercises_hash")
    runs_per_variant = session.get("runs_per_variant")
    if exercises_hash is None or runs_per_variant is None:
        return False
    return (
        record.get("exercises_hash") == exercises_hash
        and record.get("runs_per_variant") == runs_per_variant
        and record.get("binding_profile", "") == session.get("target_binding_profile", "")
    )


def _matching_session_records(session: dict[str, Any], findings_doc: dict[str, Any]) -> list[dict[str, Any]]:
    """Findings session records of the same selection and run count, newest first.

    The findings file is per pipeline id, so every target hash section is the same target even
    after an applied change moved the content hash.
    """
    records = [
        record
        for target in (findings_doc.get("targets") or {}).values()
        for record in target.get("sessions") or []
        if _matches_selection(record, session)
    ]
    return sorted(records, key=lambda record: record.get("recorded_at") or "", reverse=True)


def _baseline_record_tokens(record: dict[str, Any]) -> float | None:
    runs = record.get("runs") or []
    tokens = [(run.get("metrics") or {}).get("total_tokens") for run in runs]
    if not runs or any(value is None for value in tokens):
        return None
    return sum(tokens)


def _newest_matching_baseline(session: dict[str, Any], findings_doc: dict[str, Any]) -> tuple[str, StepCost] | None:
    candidates = []
    for target in (findings_doc.get("targets") or {}).values():
        for record in target.get("baselines") or []:
            tokens = _baseline_record_tokens(record) if _matches_selection(record, session) else None
            if tokens is not None:
                measured_at = record.get("measured_at") or ""
                candidates.append((measured_at, StepCost("baseline", tokens, f"findings baseline {measured_at}")))
    return max(candidates, key=lambda candidate: candidate[0]) if candidates else None


def _newest_session_record_cost(
    kind: str, session: dict[str, Any], findings_doc: dict[str, Any]
) -> tuple[str, StepCost] | None:
    for record in _matching_session_records(session, findings_doc):
        tokens = _latest_group_tokens(record.get("attempt_ledger") or [], kind)
        if tokens is not None:
            return (
                record.get("recorded_at") or "",
                StepCost(kind, tokens, f"findings session {record.get('session')}"),
            )
    return None


def last_measured_cost(kind: str, session: dict[str, Any], findings_doc: dict[str, Any]) -> StepCost | None:
    """The last measured cost of the same step, or None when the step has never been measured."""
    ledger_tokens = _latest_group_tokens(session.get("attempt_ledger") or [], kind)
    if ledger_tokens is not None:
        return StepCost(kind, ledger_tokens, _SOURCE_SESSION_LEDGER)
    candidates = [_newest_session_record_cost(kind, session, findings_doc)]
    if kind == "baseline":
        candidates.append(_newest_matching_baseline(session, findings_doc))
    found = [candidate for candidate in candidates if candidate is not None]
    return max(found, key=lambda candidate: candidate[0])[1] if found else None


def projected_cost(kind: str, session: dict[str, Any], findings_doc: dict[str, Any]) -> StepCost | None:
    """What a step will cost: its last measured cost, or None when nothing comparable was measured.

    A findings file whose target was never measured on its own still holds comparable figures: a
    hypothesis or a confirmation runs the whole (changed) target on the same exercises. The newest
    one stands in for the ``target`` step; of two recorded together, the larger.
    """
    measured = last_measured_cost(kind, session, findings_doc)
    if measured is not None or kind != "target":
        return measured
    found = [
        candidate
        for kind in ("hypothesis", "confirmation")
        if (candidate := _newest_session_record_cost(kind, session, findings_doc)) is not None
    ]
    if not found:
        return None
    _, cost = max(found, key=lambda candidate: (candidate[0], candidate[1].tokens))
    return StepCost("target", cost.tokens, f"last {cost.kind}, {cost.source}")


def check_step(kind: str, iteration: int, session: dict[str, Any], findings_doc: dict[str, Any]) -> BudgetCheck:
    """Project one step against the session budget before it starts."""
    spent = ledger_spend(session.get("attempt_ledger") or [])
    budget = (session.get("loop_state") or {}).get("budget")
    cost = projected_cost(kind, session, findings_doc)
    return BudgetCheck(
        kind=kind,
        iteration=iteration,
        spent=spent,
        projected=cost.tokens if cost else None,
        budget=budget,
        source=cost.source if cost else None,
    )


def record_unbounded(session: dict[str, Any], check: BudgetCheck) -> None:
    """Note that a step ran with no prior measurement to project from."""
    entry = {"kind": check.kind, "iteration": check.iteration}
    unbounded = session.setdefault("unbounded_steps", [])
    if entry not in unbounded:
        unbounded.append(entry)


def record_refusal(session: dict[str, Any], check: BudgetCheck) -> None:
    """Record that a step was not started; `ledger_index` marks where post-stop spend begins."""
    session["budget_refusal"] = {
        "kind": check.kind,
        "iteration": check.iteration,
        "spent": check.spent,
        "projected": check.projected,
        "budget": check.budget,
        "source": check.source,
        "ledger_index": len(session.get("attempt_ledger") or []),
    }


def _tokens_text(value: float | None) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _projection_text(spent: float, projected: float | None, source: str | None, budget: float | None) -> str:
    return (
        f"{_tokens_text(spent)} spent + {_tokens_text(projected)} projected from the "
        f"last comparable measurement ({source}) > budget {_tokens_text(budget)}"
    )


def projection_text(check: BudgetCheck) -> str:
    """Why a disallowed step does not fit, for a step whose refusal does not stop the session."""
    return _projection_text(check.spent, check.projected, check.source, check.budget)


def refusal_reason(refusal: dict[str, Any]) -> str:
    projection = _projection_text(refusal["spent"], refusal["projected"], refusal["source"], refusal["budget"])
    return (
        f"{STOP_TOKEN_BUDGET_PROJECTED}: {refusal['kind']} (iteration {refusal['iteration']}) "
        f"not started -- {projection}"
    )


def find_overshoot(ledger: list[dict[str, Any]], budget: float | None) -> dict[str, Any] | None:
    """The ledger entry that first pushed cumulative spend past the budget, or None."""
    if budget is None:
        return None
    total = 0
    crossing: dict[str, Any] | None = None
    for entry in ledger:
        total += entry.get("tokens") or 0
        if crossing is None and total > budget:
            crossing = {"kind": entry.get("kind"), "iteration": entry.get("iteration")}
    if crossing is None:
        return None
    return {"amount": total - budget, **crossing}


def derive_budget(
    session_like: dict[str, Any], findings_doc: dict[str, Any], *, baseline_cached: bool, iteration_cap: int,
    target_measurement: bool = False,
) -> tuple[float | None, str]:
    """Budget = projected baseline cost + iteration_cap * the largest measured iteration cost.

    ``target_measurement`` adds the projected cost of measuring the unmodified target, which a
    session does when its baseline is a separate pipeline and no such measurement is cached.

    Returns (None, reason) naming what the findings file lacks when either figure is absent.
    """
    fresh_session = {**session_like, "attempt_ledger": []}
    if baseline_cached:
        baseline_tokens: float | None = 0
        baseline_text = "0 (cached baseline)"
    else:
        baseline_cost = projected_cost("baseline", fresh_session, findings_doc)
        baseline_tokens = baseline_cost.tokens if baseline_cost else None
        baseline_text = (
            f"{_tokens_text(baseline_tokens)} (baseline, {baseline_cost.source})" if baseline_cost else ""
        )
    target_tokens: float | None = 0
    target_text = ""
    if target_measurement:
        target_cost = projected_cost("target", fresh_session, findings_doc)
        target_tokens = target_cost.tokens if target_cost else None
        target_text = (
            f"{_tokens_text(target_tokens)} unmodified target ({target_cost.source}) + " if target_cost else ""
        )
    iteration_tokens: float | None = None
    iteration_source = ""
    for record in _matching_session_records(fresh_session, findings_doc):
        totals = _iteration_totals(record.get("attempt_ledger") or [])
        if totals:
            iteration_tokens = max(totals.values())
            iteration_source = f"findings session {record.get('session')}"
            break
    missing = []
    if baseline_tokens is None:
        missing.append("measured baseline cost")
    if target_tokens is None:
        missing.append("measured cost of the unmodified target")
    if iteration_tokens is None:
        missing.append("measured iteration cost")
    if missing:
        return None, "the findings file holds no " + " and no ".join(missing) + " for this exercise selection"
    budget = baseline_tokens + target_tokens + iteration_cap * iteration_tokens
    return budget, (
        f"{_tokens_text(baseline_tokens)} baseline + {target_text}{iteration_cap} iterations x "
        f"{_tokens_text(iteration_tokens)} per iteration = {_tokens_text(budget)}; "
        f"baseline {baseline_text}; iteration cost from {iteration_source}"
    )


def is_all_mock(
    target_doc: dict[str, Any],
    baseline_doc: dict[str, Any],
    opted_in_exercises: list[str],
    target_binding_profile: str = "",
) -> bool:
    """True only when every target measurement runs on the mock binding and no non-mock exercise was opted in.

    An explicit `target_binding_profile` replaces the declared profile of every measured run:
    `mock` is all-mock and `default` never is. Blank falls back to the pipelines' own declarations.
    """

    def binding_profile(doc: dict[str, Any]) -> str | None:
        return (doc.get("pipeline") or {}).get("binding_profile")

    if target_binding_profile:
        return target_binding_profile == "mock" and not opted_in_exercises
    return (
        binding_profile(target_doc) == "mock"
        and binding_profile(baseline_doc) == "mock"
        and not opted_in_exercises
    )
