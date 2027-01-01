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

"""Measurement runner for the pipeline improver.

The only place a hypothesis actually runs: for each of N runs of each named
exercise, it executes the target pipeline through ``artalized-engine exercise
run`` (fresh scratch workspace, isolated identity DB, HITL pauses answered by
the exercise), then reads cost/usage straight off the run's isolated DB --
never estimated. Branch and outcome-check evaluation live in the engine, not
here. Self-contained (stdlib + PyYAML only), imported the same way as the other
improver scripts.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
import uuid as uuid_module
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline-edit-common" / "scripts"))

import improver_exercises as exercises_mod  # noqa: E402
import improver_rule_guard  # noqa: E402
import improver_trace  # noqa: E402
import improver_usage  # noqa: E402
import run_measurement  # noqa: E402

_SIMULATED_USER_KEY = improver_trace.SIMULATED_USER_KEY
_read_node_outputs = improver_trace.read_node_outputs

# Usage columns, ledger aggregation and node naming live in the shared run_measurement module.
_USAGE_COLUMNS = run_measurement.USAGE_COLUMNS

_DEFAULT_RUN_TIMEOUT_SECONDS = 600
_MODEL_FREE_NODE_TYPES = frozenset({"start", "script", "review"})


class MeasurementError(Exception):
    """Raised when a run cannot be measured at all (isolation breach, timeout, ...).

    ``attempts`` carries ledger-shaped dicts (run_id, status, tokens, wall-clock) for every
    live run of the measurement, the completed ones before the failing one, so their spend is
    still recorded.
    """

    attempts: list[dict[str, Any]]

    def __init__(self, message: str = "", attempts: list[dict[str, Any]] | None = None) -> None:
        super().__init__(message)
        self.attempts = attempts or []


class MeasurementRejected(MeasurementError):
    """Raised when the engine refused the measured pipeline before any run started.

    The refused run spent nothing: its ``rejected`` entry has no run id and no
    tokens, and the message carries the engine's validation errors.
    """


class IsolationBreached(MeasurementError):
    """Raised when a measurement changed the caller's workspace: never a failure to continue past."""


@dataclass
class RunMeasurement:
    """The outcome of one measured run of the target pipeline."""

    passed: bool
    failed_checks: list[str]
    status: str | None
    run_id: str | None
    metrics: dict[str, Any]
    simulated_user_usage: dict[str, Any] | None
    served_models: list[str]
    # The isolated scratch workspace this run executed in -- its own
    # `.artalized/exercise-state.db` still holds this run's full node_runs
    # history after the fact, which the harness generator (task 05) needs
    # to replay upstream outputs for a touched-nodes-only remeasurement.
    workspace: str | None = None
    # The named exercise this run executed.
    exercise: str | None = None
    # Identifies what produced this measurement (engine/pack/framework versions,
    # AI CLI version, served model per node, pipeline content hash, exercise name).
    # None on measurements cached before provenance was recorded.
    provenance: dict[str, Any] | None = None
    # Observable behaviour of the run (files, git operations, declared outputs, HITL,
    # decision points). None on measurements cached before traces were captured.
    trace: dict[str, Any] | None = None
    # Per-agent-node offered/called/classified tool data; None on older cached measurements.
    usage: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _workspace_fingerprint(workspace: Path, live_target_yaml: Path | None) -> str:
    """A cheap tree-state fingerprint used to assert the caller workspace is untouched.

    The improver's own directory is left out: the measured copies are written there, and git lists
    them once somebody has committed that directory.
    """
    status = subprocess.run(
        ["git", "status", "--porcelain", "--", ".", ":(exclude).artalized/improver"],
        cwd=workspace, capture_output=True, text=True, check=False,
    )
    live_bytes = live_target_yaml.read_bytes() if live_target_yaml and live_target_yaml.is_file() else b""
    return status.stdout + "\0" + repr(live_bytes)


def _per_node_metrics(node: run_measurement.NodeMeasurement) -> dict[str, Any]:
    """A node's raw usage columns, cost, served model and wall-clock, as recorded."""
    return dict(node.usage) | {
        "reported_cost": node.reported_cost,
        "served_model": node.served_model,
        "wall_clock_seconds": node.wall_clock_seconds,
    }


_PLACEHOLDER_ID_PATTERN = re.compile(r"^(node-\d+|todo|example|placeholder)$", re.IGNORECASE)


def _r1_violations(nodes: dict[str, Any]) -> int:
    """R1: every node declares a `label` distinct from its own id."""
    return sum(
        1 for node_id, node in nodes.items()
        if isinstance(node, dict) and (not node.get("label") or node.get("label") == node_id)
    )


def _has_typed_outputs(node: dict[str, Any]) -> bool:
    """Whether `node` declares a typed output schema, by whichever key it uses.

    The engine parses an agent node's typed schema from the `outputs:` key
    (`engine.py::_parse_output_contract`), not `output:` -- reading the
    wrong key here always counted a real `outputs:` map as untyped
    (bug-019). A contract-based agent node (`contract:` set) is compliant by
    construction: the engine rejects an inline `outputs:` on it, since the
    schema is sourced from the contract file instead.
    """
    if node.get("contract") is not None:
        return True
    outputs = node.get("outputs")
    if not isinstance(outputs, dict) or not outputs:
        return False
    return all(isinstance(value, dict) and value.get("type") for value in outputs.values())


def _r3_violations(nodes: dict[str, Any]) -> int:
    """R3: an `agent` node declares typed outputs (inline or via contract)."""
    return sum(
        1 for node in nodes.values()
        if isinstance(node, dict) and node.get("type") == "agent" and not _has_typed_outputs(node)
    )


def _r5_violations(doc: dict[str, Any]) -> int:
    """R5: the pipeline sets `binding_profile` explicitly rather than the implicit default."""
    return 0 if doc.get("pipeline", {}).get("binding_profile") else 1


def _r8_violations(doc: dict[str, Any], nodes: dict[str, Any]) -> int:
    """R8: the pipeline id and every node id are stable, descriptive slugs, not placeholders."""
    ids = [doc.get("pipeline", {}).get("id", "")] + list(nodes.keys())
    return sum(1 for candidate in ids if _PLACEHOLDER_ID_PATTERN.match(candidate))


# Statically-checkable rulebook rules this measurement runner can evaluate
# without an agent judge. R2/R4/R6/R7 need semantic or dataflow judgment
# (is a transform "deterministic", is an input "unused", does prompt text
# match a contract's own wording, can an edge condition be traced back to a
# concrete upstream value) that a regex/structural check on the YAML alone
# cannot answer soundly; scoping the measured metric to R1/R3/R5/R8 is a
# documented v1 deviation (bug-009's resolution notes), not an oversight.
_STATIC_RULEBOOK_CHECKS: dict[str, Any] = {
    "R1": lambda doc, nodes: _r1_violations(nodes),
    "R3": lambda doc, nodes: _r3_violations(nodes),
    "R5": lambda doc, nodes: _r5_violations(doc),
    "R8": lambda doc, nodes: _r8_violations(doc, nodes),
}


def _rulebook_text(rulebook_path: Path | None) -> str:
    if rulebook_path and Path(rulebook_path).is_file():
        return Path(rulebook_path).read_text(encoding="utf-8")
    return ""


def _rulebook_declares(rulebook_text: str, rule_id: str) -> bool:
    """Whether a rule applies: its numbered line is present, or no rulebook was supplied."""
    return not rulebook_text or bool(re.search(rf"^{rule_id}\.", rulebook_text, re.MULTILINE))


def _count_rulebook_violations(pipeline_path: Path, rulebook_path: Path | None) -> int:
    """Count violations of every statically-checkable rule the supplied rulebook declares.

    Previously this hardcoded a single (and subtly wrong -- it never checked
    "distinct from its id") R1 check regardless of which rulebook was
    supplied, so a user-supplied rulebook, or any of the shipped rules
    R2-R8, could never move this metric (bug-009). A rule is applied only
    when its own numbered line (``R<n>.``) appears in the rulebook text, so
    a caller's custom rulebook that omits a rule does not get penalized for
    it; with no rulebook given, every statically-checkable rule applies.
    """
    import yaml

    doc = yaml.safe_load(pipeline_path.read_text(encoding="utf-8"))
    nodes = doc.get("pipeline", {}).get("nodes", {})

    rulebook_text = _rulebook_text(rulebook_path)
    total = 0
    for rule_id, check in _STATIC_RULEBOOK_CHECKS.items():
        if _rulebook_declares(rulebook_text, rule_id):
            total += check(doc, nodes)
    return total


def _rule_guard_violations(
    pipeline_path: Path,
    live_target_yaml: Path | None,
    caller_workspace: Path,
    rulebook_path: Path | None,
    is_harness: bool,
) -> list[dict[str, Any]]:
    """R9 violations of a variant against the session's original target.

    A harness replaces nodes with replay scripts by construction, so it is never
    compared; the whole-target confirmation of a harnessed keep is.
    """
    if is_harness or live_target_yaml is None or not live_target_yaml.is_file():
        return []
    if not _rulebook_declares(_rulebook_text(rulebook_path), improver_rule_guard.RULE_ID):
        return []
    return improver_rule_guard.rule_guard_violations(live_target_yaml, pipeline_path, caller_workspace)


def _failed_check_details(report: dict[str, Any]) -> list[str]:
    """The engine report's failed branch assertion and failed checks, as readable details."""
    details: list[str] = []
    if not report.get("branch_ok", True):
        details.append(report.get("branch_detail", "declared branch was not taken"))
    details.extend(check["detail"] for check in report.get("checks", []) if not check["passed"])
    return details


def measure_variant(
    pipeline_path: str | Path,
    exercises: exercises_mod.ExerciseSelection,
    runs: int,
    binding_profile: str,
    caller_workspace: str | Path,
    timeout_seconds: int = _DEFAULT_RUN_TIMEOUT_SECONDS,
    live_target_yaml: str | Path | None = None,
    replay_dir: str | Path | None = None,
    skip_exercise_checks: bool = False,
    rulebook_path: str | Path | None = None,
    pack: str | None = None,
    pack_pipeline_id: str | None = None,
    preparations: Sequence[str] = (),
) -> list[RunMeasurement]:
    """Measure `pipeline_path` (a scratch pipeline copy) `runs` times per exercise, isolated.

    Every selected exercise runs ``runs`` times, so the result holds
    ``runs * len(exercises.names)`` measurements, each tagged with its
    exercise. The exercises file of ``exercises.source_pipeline_path`` is
    placed beside ``pipeline_path`` so a scratch, baseline or harness copy
    resolves the same named exercises.

    ``replay_dir`` names a harness's sibling replay-payload directory to copy
    into each run's workspace -- only needed when ``pipeline_path`` is a
    harness generated by ``improver_harness`` for a touched-nodes-only
    remeasurement. Its ``replay_<node>`` script nodes run
    ``cat <replay_dir_name>/<node>.txt`` relative to the run's workspace
    (bug-003).

    ``skip_exercise_checks`` treats a run as passed whenever it completes,
    ignoring the exercise's branch and checks: a harnessed measurement only
    ever exercises a subset of the target's nodes, so a check naming a node
    outside that subset would evaluate against output that was never produced
    by this run and fail spuriously (bug-003) -- checks are only meaningful
    against a whole-target measurement.

    ``pack`` measures every run under that pack's identity (the target is
    registered in a pack, so its scratch variants resolve the pack's bindings
    and ``$ARTALIZED_PACK_ROOT``); ``pack_pipeline_id`` names the shipped
    pipeline a variant with a different own id (a harness) stands in for.

    ``preparations`` are operator-supplied command lines that prepare each
    run's fixture repo (see ``improver_exercises.run_exercise``).
    """
    pipeline_path = Path(pipeline_path)
    caller_workspace = Path(caller_workspace)
    live_target_yaml_path = Path(live_target_yaml) if live_target_yaml else None
    overlays = [Path(replay_dir)] if replay_dir and Path(replay_dir).is_dir() else []

    exercises_mod.place_exercises_sibling(
        exercises.source_pipeline_path, pipeline_path, keep_branch=not skip_exercise_checks
    )
    pipeline_id = _pipeline_id_of(pipeline_path)
    pipeline_doc = _load_pipeline_doc(pipeline_path)

    session_id = uuid_module.uuid4().hex[:12]
    variant_name = pipeline_path.stem
    session_root = caller_workspace / ".artalized" / "improver" / session_id / "runs" / variant_name

    before_fingerprint = _workspace_fingerprint(caller_workspace, live_target_yaml_path)
    rulebook_violations = _count_rulebook_violations(
        pipeline_path, Path(rulebook_path) if rulebook_path else None
    )
    rule_guard_violations = _rule_guard_violations(
        pipeline_path, live_target_yaml_path, caller_workspace,
        Path(rulebook_path) if rulebook_path else None, bool(overlays),
    )

    # Version probes shell out, so they run once per variant; each run attaches
    # its own exercise name and served models.
    shared_provenance = run_measurement.collect_provenance(
        workspace=caller_workspace,
        pipeline_path=pipeline_path,
        exercise_name="",
        served_models_per_node={},
    )

    measurements: list[RunMeasurement] = []
    for run_index in range(runs):
        for exercise_name in exercises.names:
            run_dir = session_root / f"{run_index}-{exercise_name}"
            run_dir.mkdir(parents=True, exist_ok=True)
            run_started = time.monotonic()
            try:
                report = exercises_mod.run_exercise(
                    pipeline_path, exercise_name, caller_workspace, binding_profile, run_dir,
                    not skip_exercise_checks, overlays, timeout_seconds,
                    pack=pack, pack_pipeline_id=pack_pipeline_id, preparations=preparations,
                )
            except exercises_mod.ExerciseRejected as error:
                raise MeasurementRejected(
                    str(error),
                    attempts=[
                        *_completed_attempts(measurements),
                        _rejected_attempt(time.monotonic() - run_started),
                    ],
                ) from error
            except exercises_mod.ExerciseError as error:
                raise MeasurementError(
                    str(error),
                    attempts=[
                        *_completed_attempts(measurements),
                        *_partial_attempts(run_dir, pipeline_id, time.monotonic() - run_started),
                    ],
                ) from error
            elapsed_seconds = time.monotonic() - run_started

            db_path = Path(report["db_path"])
            workspace_copy = Path(report["workspace"])
            record = run_measurement.read_run(db_path, pipeline_id=pipeline_id)
            target_nodes = [node for node in record.nodes if node.node_id != _SIMULATED_USER_KEY]
            target_record = run_measurement.RunRecord(
                run_id=record.run_id, status=record.status, nodes=target_nodes,
                wall_clock_seconds=record.wall_clock_seconds,
            )
            reported_nodes = [
                node for node in target_nodes if any(v is not None for v in node.usage.values())
            ]
            used_no_ai = _used_no_ai(target_nodes, pipeline_doc)
            served_models = sorted({node.served_model for node in target_nodes if node.served_model})
            failed_checks = [] if skip_exercise_checks else _failed_check_details(report)

            # Captured before anything else could mutate the kept scratch workspace;
            # the engine's pristine baseline stands in for the snapshot the run started from.
            trace = improver_trace.capture_trace(
                db_path, record.run_id, workspace_copy,
                Path(report.get("baseline") or workspace_copy), pipeline_doc,
            )
            usage = improver_usage.capture_usage(db_path, record.run_id, pipeline_doc)

            tool_calls = improver_usage.tool_call_counts(db_path, record.run_id)
            turns = improver_usage.turn_counts(db_path, record.run_id)
            per_node = {node.key: _per_node_metrics(node) for node in target_nodes}
            for node_key, count in tool_calls.items():
                if node_key in per_node:
                    per_node[node_key]["tool_calls"] = count
            for node_key, count in turns.items():
                if node_key in per_node:
                    per_node[node_key]["turns"] = count

            provenance = dict(shared_provenance) | {
                "exercise_name": exercise_name,
                "served_models": {node.key: node.served_model for node in target_nodes},
            }

            measurements.append(
                RunMeasurement(
                    passed=not failed_checks and record.status == "completed",
                    failed_checks=failed_checks,
                    status=record.status,
                    run_id=record.run_id,
                    metrics={
                        "total_tokens": 0 if used_no_ai else run_measurement.total_tokens(target_record),
                        "cost": 0.0 if used_no_ai else run_measurement.total_cost(target_record),
                        # The engine-recorded run span excludes the exercise runner's
                        # snapshot materialization; the subprocess time is the fallback.
                        "wall_clock_seconds": (
                            record.wall_clock_seconds
                            if record.wall_clock_seconds is not None
                            else elapsed_seconds
                        ),
                        "agent_node_count": len(reported_nodes),
                        "rulebook_violations": rulebook_violations,
                        "rule_guard_violations": rule_guard_violations,
                        "per_node": per_node,
                    },
                    simulated_user_usage=None,
                    served_models=served_models,
                    workspace=str(workspace_copy),
                    exercise=exercise_name,
                    provenance=provenance,
                    trace=trace,
                    usage=usage,
                )
            )

    after_fingerprint = _workspace_fingerprint(caller_workspace, live_target_yaml_path)
    if before_fingerprint != after_fingerprint:
        raise IsolationBreached(
            "caller workspace changed during measurement -- isolation was breached",
            attempts=_completed_attempts(measurements),
        )

    return measurements


def _used_no_ai(nodes: list[run_measurement.NodeMeasurement], pipeline_doc: dict[str, Any]) -> bool:
    """Whether the run reached no node that could call a model, which makes its figure 0, not unknown.

    A pipeline that has nothing to do often ends before its AI step. Leaving such a run out of the
    medians would hide that it cost nothing.
    """
    declared = pipeline_doc.get("pipeline", {}).get("nodes") or {}
    reached = [node for node in nodes if node.status in ("completed", "failed")]
    types = [(declared.get(node.short_id or node.node_id) or {}).get("type") for node in reached]
    return bool(reached) and all(node_type in _MODEL_FREE_NODE_TYPES for node_type in types)


def _completed_attempts(measurements: list[RunMeasurement]) -> list[dict[str, Any]]:
    """Ledger-shaped records of the runs that finished before their measurement was aborted."""
    return [
        {
            "run_id": measurement.run_id, "status": measurement.status,
            "tokens": measurement.metrics["total_tokens"], "cost": measurement.metrics["cost"],
            "wall_clock_seconds": measurement.metrics["wall_clock_seconds"], "passed": measurement.passed,
        }
        for measurement in measurements
    ]


def _rejected_attempt(elapsed_seconds: float) -> dict[str, Any]:
    """Ledger-shaped record of a run the engine refused before it started."""
    return {
        "run_id": None, "status": "rejected", "tokens": None, "cost": None,
        "wall_clock_seconds": elapsed_seconds, "passed": False,
    }


def _partial_attempts(run_dir: Path, pipeline_id: str, elapsed_seconds: float) -> list[dict[str, Any]]:
    """Ledger-shaped record of an exercise run that failed to finish, from whatever its DB holds.

    The exercise runner keeps its scratch workspace under ``run_dir``; a run
    that timed out or produced no report still left its state database there.
    """
    entry: dict[str, Any] = {
        "run_id": None, "status": "timeout", "tokens": None, "cost": None,
        "wall_clock_seconds": elapsed_seconds, "passed": False,
    }
    try:
        db_path = next(run_dir.glob("*/repo/.artalized/exercise-state.db"))
        record = run_measurement.read_run(db_path, pipeline_id=pipeline_id)
        entry.update(run_id=record.run_id, tokens=run_measurement.total_tokens(record),
                     cost=run_measurement.total_cost(record))
    except Exception:  # noqa: BLE001 - best effort; the run may not have written anything
        pass
    return [entry]


def _load_pipeline_doc(pipeline_path: Path) -> dict[str, Any]:
    import yaml

    return yaml.safe_load(pipeline_path.read_text(encoding="utf-8")) or {}


def _pipeline_id_of(pipeline_path: Path) -> str:
    import yaml

    doc = yaml.safe_load(pipeline_path.read_text(encoding="utf-8"))
    return doc["pipeline"]["id"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Pipeline improver measurement runner")
    parser.add_argument("--pipeline", required=True)
    parser.add_argument("--exercises-from", required=True, help="Pipeline declaring the exercises")
    parser.add_argument("--exercise", action="append", help="Exercise name (default: every one)")
    parser.add_argument("--runs", required=True, type=int)
    parser.add_argument("--binding-profile", required=True)
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--pack", help="Measure under this pack's identity (bare pack name)")
    parser.add_argument(
        "--pack-pipeline-id", help="With --pack: the shipped pipeline id the variant stands in for"
    )
    parser.add_argument(
        "--prepare", action="append", default=[],
        help="Fixture preparation command line (repeatable); the engine appends the repo path",
    )
    args = parser.parse_args(argv)

    names = args.exercise or [
        info.name
        for info in exercises_mod.list_exercises(
            args.exercises_from, args.workspace, pack=args.pack,
            pack_pipeline_id=args.pack_pipeline_id,
        )
    ]
    selection = exercises_mod.ExerciseSelection(Path(args.exercises_from), names)
    measurements = measure_variant(
        args.pipeline, selection, args.runs, args.binding_profile, args.workspace,
        pack=args.pack, pack_pipeline_id=args.pack_pipeline_id, preparations=args.prepare,
    )
    Path(args.out).write_text(
        json.dumps([m.to_dict() for m in measurements], indent=2, default=str), encoding="utf-8"
    )
    print(str(Path(args.out).resolve()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
