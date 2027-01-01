#!/usr/bin/env python3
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

"""Pipeline-node driver for the pipeline-improver pipeline (task 07).

Every step of `packs/artalized/pipelines/pipeline-improver.yaml` that is a
`script` node calls this one file with a subcommand, so the pipeline itself
stays a thin declarative wrapper around tasks 01-06's already-tested library
modules (`improver_exercises`, `improver_findings`, `improver_measure`,
`improver_harness`, `improver_decide`). Each subcommand reads the node's
resolved `input:` map from `$ARTALIZED_INPUT_FILE` and writes its typed
`outputs:` as JSON to `$ARTALIZED_OUTPUT_FILE`, per REQ-PIPELINE-034.

Genericity: every path this module touches is resolved from the caller
workspace (`$ARTALIZED_WORKSPACE_ROOT`) or the resolved pack root
(`$ARTALIZED_PACK_ROOT`) -- never a repository-relative path -- and nothing
here names any framework other than Artalized itself.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline-edit-common" / "scripts"))

import improver_backport as backport_mod  # noqa: E402
import improver_budget  # noqa: E402
import improver_decide as decide_mod  # noqa: E402
import improver_exercises as exercises_mod  # noqa: E402
import pipeline_edit_common as edit_common_mod  # noqa: E402
import improver_findings as findings_mod  # noqa: E402
import improver_harness as harness_mod  # noqa: E402
import improver_inputs as inputs_mod  # noqa: E402
import improver_inventory as inventory_mod  # noqa: E402
import improver_measure as measure_mod  # noqa: E402
import improver_offload as offload_mod  # noqa: E402
import improver_overlap as overlap_mod  # noqa: E402
import improver_summary as summary_mod  # noqa: E402
import improver_usage as usage_mod  # noqa: E402

_WORKSPACE_ENV = "ARTALIZED_WORKSPACE_ROOT"
_ADDITIONAL_CONTEXT_ENV = "ARTALIZED_ADDITIONAL_CONTEXT"
_INPUT_FILE_ENV = "ARTALIZED_INPUT_FILE"
_OUTPUT_FILE_ENV = "ARTALIZED_OUTPUT_FILE"
_SESSION_STATE_NAME = "session.json"
# The proposal's diff lives in the session directory, not in a node input: the engine
# sets no environment variable for a script-node input above its per-variable ceiling
# (16 KiB), and a diff against a generated pipeline is routinely larger.
_PROPOSAL_DIFF_NAME = "proposal.diff"
_REPORT_DETAIL_NAME = "report-detail.md"
# `apply` takes the gate's output (the closing report) as an input, and the engine sets no
# environment variable for a script-node input above 16,384 bytes, so the report stays under this
# cap with headroom.
_REPORT_MAX_BYTES = 15_000
# Sections that grow with the target (one entry per node, or the whole diff), largest first to move.
_REPORT_MOVABLE_SECTIONS = ("## Offered vs used context", "## Cumulative diff")
# The `exercise run --binding-profile` choices; blank keeps the target's declared profile.
_TARGET_BINDING_PROFILES = ("", "default", "mock")


class DriverError(Exception):
    """Raised for any refusal this driver reports on stderr with a non-zero exit."""


def _read_inputs() -> dict[str, str]:
    input_file = os.environ.get(_INPUT_FILE_ENV)
    if not input_file:
        return {}
    return json.loads(Path(input_file).read_text(encoding="utf-8"))


def _write_outputs(outputs: dict[str, Any]) -> None:
    output_file = os.environ.get(_OUTPUT_FILE_ENV)
    if not output_file:
        raise DriverError("$ARTALIZED_OUTPUT_FILE is not set")
    Path(output_file).write_text(json.dumps(outputs), encoding="utf-8")


def _workspace_root(session: dict[str, Any] | None = None, override: str = "") -> Path:
    """Resolve the workspace a step operates on.

    An explicit ``override`` (the ``workspace_root`` input, honoured at
    ``validate``) or the ``workspace_root`` persisted in the session redirects
    the run to a disposable copy; otherwise the caller's own workspace is used.
    """
    redirected = override or (session or {}).get("workspace_root", "")
    if redirected:
        return Path(redirected).resolve()
    root = os.environ.get(_WORKSPACE_ENV)
    if not root:
        raise DriverError(f"${_WORKSPACE_ENV} is not set")
    return Path(root).resolve()


_NO_ROUTE_REASON = "no generator or backport route"

# Backport statuses meaning the approved change reached its source (or an overlay
# the regeneration check accepted); `inexpressible` and `failed` carried nothing.
_CARRIED_BACKPORT_STATUSES = (backport_mod.STATUS_BACKPORTED, backport_mod.STATUS_OVERLAY_ONLY)


@dataclass
class ResolvedTarget:
    """A pipeline reference resolved to its YAML and the pack that owns it (None: workspace-owned)."""

    pack: str | None
    pipeline_id: str
    source_path: Path


_SCRATCH_SIBLING_SUFFIXES = (".config.json", ".context.md", ".sessions.json")


def _declared_pipeline_id(path: Path) -> str | None:
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 - a malformed sibling pipeline is not our concern here
        return None
    pipeline = document.get("pipeline") if isinstance(document, dict) else None
    declared = pipeline.get("id") if isinstance(pipeline, dict) else None
    return declared if isinstance(declared, str) else None


def _find_workspace_pipeline(workspace: Path, pipeline_id: str) -> Path:
    """Resolve a registered pipeline id to its YAML under `.artalized/pipelines/`."""
    pipelines_dir = workspace / ".artalized" / "pipelines"
    if not pipelines_dir.is_dir():
        raise DriverError(
            f"target pipeline {pipeline_id!r} not found: no .artalized/pipelines/ directory "
            f"in workspace {workspace}"
        )
    for candidate in sorted(pipelines_dir.rglob("*.yaml")):
        if _declared_pipeline_id(candidate) == pipeline_id:
            return candidate
    raise DriverError(f"target pipeline {pipeline_id!r} not found under {pipelines_dir}")


def _split_pack_reference(reference: str) -> tuple[str, str] | None:
    """`(pack, pipeline id)` for a `<pack>:<id>` reference, None for a bare id."""
    pack, separator, pipeline_id = reference.partition(":")
    if not separator or not pack or not pipeline_id or "/" in pack or "\\" in pack:
        return None
    return pack, pipeline_id


def _resolve_target(workspace: Path, reference: str) -> ResolvedTarget:
    """Resolve a target reference: a bare id (workspace pipelines) or `<pack>:<id>` (any pack layer).

    The pack form goes through the engine's shared pack-layer resolver, so the
    installed copy is found wherever the pack's layers put it.
    """
    split = _split_pack_reference(reference)
    if split is None:
        return ResolvedTarget(None, reference, _find_workspace_pipeline(workspace, reference))
    pack, pipeline_id = split
    completed = subprocess.run(
        ["artalized-engine", "resolve-pipeline", reference, "--workspace", str(workspace)],
        capture_output=True, text=True, check=False,
    )
    if completed.returncode != 0:
        raise DriverError(
            f"target pipeline {reference!r} did not resolve: "
            f"{(completed.stderr or completed.stdout).strip()}"
        )
    source_path = Path(completed.stdout.strip())
    declared = _declared_pipeline_id(source_path)
    if declared != pipeline_id:
        raise DriverError(
            f"target pipeline {reference!r} resolved to {source_path}, which declares "
            f"pipeline.id {declared!r}, not {pipeline_id!r}"
        )
    return ResolvedTarget(pack, pipeline_id, source_path)


def _fixture_preparation_command(raw: str, workspace: Path) -> str:
    """The operator's fixture-preparation command line with its program made absolute, or ``""``.

    Blank means no operator preparation. The program is resolved against the
    workspace (a relative path would otherwise be looked up from inside each
    run's fixture) and must be an existing executable file or a name found on
    ``PATH``, so a typo fails at ``validate`` instead of after a paid baseline.
    """
    text = (raw or "").strip()
    if not text:
        return ""
    try:
        words = shlex.split(text)
    except ValueError as exc:
        raise DriverError(f"fixture_preparation is not a valid command line: {exc}") from exc
    program = words[0]
    if "/" in program:
        path = Path(program) if Path(program).is_absolute() else workspace / program
        if not (path.is_file() and os.access(path, os.X_OK)):
            raise DriverError(f"fixture_preparation program is not an executable file: {path}")
        words[0] = str(path)
    elif shutil.which(program) is None:
        raise DriverError(f"fixture_preparation program {program!r} was not found on PATH")
    return shlex.join(words)


def _stage_scratch_siblings(source_path: Path, scratch_path: Path) -> None:
    """Copy the pipeline's config, context and sessions siblings beside the scratch variant."""
    for suffix in _SCRATCH_SIBLING_SUFFIXES:
        sibling = source_path.parent / f"{source_path.stem}{suffix}"
        if sibling.is_file():
            shutil.copy2(sibling, scratch_path.parent / f"{scratch_path.stem}{suffix}")


#: The runs of the unchanged touched nodes, beside which a harnessed measurement is judged.
_HARNESS_BEFORE_NAME = "before_harness.json"


def _pack_arguments(session: dict[str, Any], baseline: bool = False) -> dict[str, str | None]:
    """The pack identity every measured run of the target (or of the baseline pipeline) carries.

    The same identity on every run kind keeps measurements comparable. The
    shipped id is passed explicitly, whatever file a variant is written to.
    """
    if baseline:
        return {
            "pack": session.get("baseline_pack"),
            "pack_pipeline_id": session.get("baseline_pipeline_id"),
        }
    return {
        "pack": session.get("target_pack"),
        "pack_pipeline_id": session.get("target_pipeline_id") if session.get("target_pack") else None,
    }


def _findings_path(session: dict[str, Any]) -> Path:
    """The findings file of a session's target: beside a bare target, under the workspace for a pack target."""
    if session.get("target_pack"):
        return findings_mod.pack_findings_path(
            _workspace_root(session), session["target_pack"], session["target_pipeline_id"]
        )
    return findings_mod.findings_path(session["target_path"])


def _resolve_rulebook(workspace: Path, rulebook_input: str) -> Path:
    if rulebook_input:
        path = Path(rulebook_input)
        return path if path.is_absolute() else workspace / path
    pack_root = os.environ.get("ARTALIZED_PACK_ROOT")
    if not pack_root:
        raise DriverError("no rulebook given and $ARTALIZED_PACK_ROOT is unset to find the default")
    return Path(pack_root) / "nodes" / "pipeline-improver" / "rulebook.md"


def _session_dir(workspace: Path, run_id: str) -> Path:
    return workspace / ".artalized" / "improver" / run_id


def _keep_measured_copies_out_of_git(improver_directory: Path) -> None:
    """Have git ignore the measured copies, repositories of their own, but not the recorded findings."""
    ignore_file = improver_directory / ".gitignore"
    if not ignore_file.exists():
        ignore_file.write_text("*\n!findings/\n!findings/**\n", encoding="utf-8")


def _load_session(session_dir: Path) -> dict[str, Any]:
    state_path = session_dir / _SESSION_STATE_NAME
    return json.loads(state_path.read_text(encoding="utf-8"))


def _save_session(session_dir: Path, session: dict[str, Any]) -> None:
    (session_dir / _SESSION_STATE_NAME).write_text(json.dumps(session, indent=2), encoding="utf-8")


def _exercise_selection(
    session: dict[str, Any], names: list[str] | None = None
) -> exercises_mod.ExerciseSelection:
    """The session's exercises (or a subset of them), declared by the live target."""
    return exercises_mod.ExerciseSelection(
        Path(session["target_path"]),
        names if names is not None else list(session["exercise_names"]),
    )


def _node_usage_tokens(db_path: Path, run_id: str, short_id: str, min_attempt: int = 0) -> tuple[float, int]:
    """Sum a node's own recorded token usage for attempts after `min_attempt`.

    Looked up by `short_id` (a node's own YAML key, e.g. ``propose``) --
    `node_runs.node_id` stores the node's `uuid:` when it declares one,
    which `propose` does, so matching on `node_id` would never find it.
    Reads the same `node_runs` usage columns `improver_measure._sum_usage`
    reads for a measurement run -- here for the *running* improver
    pipeline's own DB, to charge the `propose` agent's usage against the
    session's token budget (bug-012).

    Every retry of the `propose` node (the loop re-entering via `decide`'s
    `retry: from: context`) creates its own `node_runs` row keyed by its own
    `attempt` column; a caller charges each attempt's
    usage exactly once by passing back the returned max attempt as the next
    call's `min_attempt` (bug-015) -- summing every row unconditionally
    re-charged every earlier attempt on every later iteration.

    Returns `(total_new_tokens, max_attempt_seen)`; `max_attempt_seen` is
    `min_attempt` unchanged when no row past it exists yet.
    """
    import sqlite3

    if not db_path.is_file():
        return 0.0, min_attempt
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT * FROM node_runs WHERE run_id = ? AND short_id = ? AND attempt > ?",
            (run_id, short_id, min_attempt),
        ).fetchall()
    finally:
        conn.close()
    total = 0.0
    max_attempt = min_attempt
    for row in rows:
        max_attempt = max(max_attempt, row["attempt"])
        for col in measure_mod._USAGE_COLUMNS:  # noqa: SLF001 - shared constant, not a private API
            value = row[col] if col in row.keys() else None
            if value is not None:
                total += value
    return total, max_attempt


def _record_attempt(
    session: dict[str, Any],
    *,
    kind: str,
    iteration: int,
    runs: list[dict[str, Any]],
    verdict: str | None = None,
) -> None:
    """Append one ledger entry per live run. Tokens are provider-reported only (None when unreported)."""
    ledger = session.setdefault("attempt_ledger", [])
    for run in runs:
        metrics = run.get("metrics", {})
        ledger.append(
            {
                "kind": kind, "iteration": iteration, "run_id": run.get("run_id"),
                "status": run.get("status"), "passed": run.get("passed"),
                "tokens": metrics.get("total_tokens", run.get("tokens")),
                "cost": metrics.get("cost", run.get("cost")),
                "wall_clock_seconds": metrics.get("wall_clock_seconds", run.get("wall_clock_seconds")),
                "verdict": verdict,
            }
        )


def _measure_and_record(
    session: dict[str, Any], session_dir: Path | None, *, kind: str, iteration: int,
    pipeline_path: Any, exercises: exercises_mod.ExerciseSelection, runs: int,
    binding_profile: str, caller_workspace: Any,
    **measure_kwargs: Any,
) -> list[dict[str, Any]]:
    """Run `measure_variant`, recording every live run; a failed run is recorded before re-raising."""
    fixture_preparation = session.get("fixture_preparation")
    try:
        measurements = measure_mod.measure_variant(
            pipeline_path, exercises, runs, binding_profile, caller_workspace,
            preparations=[fixture_preparation] if fixture_preparation else [],
            **measure_kwargs,
        )
    except measure_mod.MeasurementError as error:
        _record_attempt(session, kind=kind, iteration=iteration, runs=error.attempts, verdict="failed")
        if session_dir is not None:
            _save_session(session_dir, session)
        raise
    runs = [m.to_dict() for m in measurements]
    _record_attempt(session, kind=kind, iteration=iteration, runs=runs)
    return runs


def _target_binding_profile(session: dict[str, Any]) -> str:
    """The binding profile every target measurement runs on (blank = the target's declared one)."""
    return session.get("target_binding_profile", "")


class BudgetRefused(Exception):
    """A measured step was not started because its projected cost would exceed the token budget.

    Deliberately not a ``MeasurementRejected``: that error makes the caller fall back to a
    whole-target measurement, which would spend the budget the refusal protects.
    """


def _gate_step(session: dict[str, Any], session_dir: Path, kind: str, iteration: int) -> None:
    """Project a measured step against the budget before it starts.

    Raises ``BudgetRefused`` (after recording the refusal and saving the session) when the step
    must not start; a step with no prior measurement is recorded as unbounded and may run.
    """
    findings_doc = findings_mod.load(_findings_path(session))
    check = improver_budget.check_step(kind, iteration, session, findings_doc)
    if not check.allowed:
        improver_budget.record_refusal(session, check)
        _save_session(session_dir, session)
        raise BudgetRefused(improver_budget.refusal_reason(session["budget_refusal"]))
    if not check.bounded:
        improver_budget.record_unbounded(session, check)


def _write_skipped_measure_outputs(after_path: Path, signature: str) -> None:
    """The `measure` outputs for a hypothesis that was not measured.

    `before_path` is a declared string output on this node -- omitting the key entirely (rather
    than an empty string) fails the engine's output-schema validation.
    """
    after_path.write_text(json.dumps([]), encoding="utf-8")
    _write_outputs({"after_path": str(after_path), "signature": signature, "skipped": "true", "before_path": ""})


def _cross_medians(runs: list[dict[str, Any]]) -> dict[str, Any]:
    return {"tokens": decide_mod.tokens_median(runs), "wall_clock": decide_mod.wall_clock_median(runs)}


def _median_pair_text(before_runs: list[dict[str, Any]], after_runs: list[dict[str, Any]], key: str) -> str:
    before, after = _cross_medians(before_runs)[key], _cross_medians(after_runs)[key]
    return f"{before} -> {after}"


def _set_attempt_verdict(session: dict[str, Any], iteration: int, verdict: str) -> None:
    """Stamp the verdict on this iteration's still-undecided hypothesis, harness and confirmation entries."""
    for entry in session.get("attempt_ledger", []):
        if entry["iteration"] == iteration and entry["verdict"] is None and entry["kind"] in (
            "hypothesis", "harness_before", "harness_after", "confirmation"
        ):
            entry["verdict"] = verdict


def _confirm_harnessed_keep(session: dict[str, Any]) -> tuple[list[dict[str, Any]], float]:
    """Whole-target confirmation run for a harnessed hypothesis provisionally kept.

    Measures the current scratch pipeline (the full target, not the
    touched-nodes-only harness) once per `runs_per_variant`, with exercise
    checks enabled, so a harnessed keep is only finalized once a real
    whole-target run confirms it does not break a downstream exercise check
    (bug-016). Returns the whole-target measurements (suitable to replace
    the harness `after_runs` as the next comparison reference, bug-017) and
    the real token spend this confirmation run cost.
    """
    workspace = _workspace_root(session)
    confirm_runs = _measure_and_record(
        session, None, kind="confirmation",
        iteration=session.get("loop_state", {}).get("iteration", 0) + 1,
        pipeline_path=session["scratch_path"], exercises=_exercise_selection(session),
        runs=session["runs_per_variant"], binding_profile=_target_binding_profile(session), caller_workspace=workspace,
        live_target_yaml=session["target_path"], rulebook_path=session["rulebook_path"],
        **_pack_arguments(session),
    )
    confirmation_tokens = sum(r["metrics"].get("total_tokens") or 0 for r in confirm_runs)
    return confirm_runs, confirmation_tokens


def _target_has_interactive_nodes(doc: dict[str, Any]) -> bool:
    nodes = doc.get("pipeline", {}).get("nodes", {})
    return any(isinstance(node, dict) and edit_common_mod.is_supervision_node(node) for node in nodes.values())


def _runs_non_interactively(info: exercises_mod.ExerciseInfo) -> bool:
    """An exercise whose trigger declares ``non_interactive`` never asks, so no simulated user answers it."""
    return info.inputs.get("non_interactive") is True


_MOCK_PROFILE = "mock"
_SKIPPED_NON_MOCK_REASON = "declares a non-mock binding_profile; not dispatched on the mock binding"


def _select_exercises(
    target_doc: dict[str, Any],
    declared: list[exercises_mod.ExerciseInfo],
    include_non_mock: bool = False,
) -> tuple[list[exercises_mod.ExerciseInfo], list[dict[str, Any]]]:
    """Split a target's exercises into the ones to measure and the ones to skip.

    The improver passes no binding-profile override, so each run uses the
    target's declared profile unless the exercise declares its own. On a
    ``mock`` target only unset or ``mock`` exercises are dispatched: any other
    profile would send the run to a real agent. ``include_non_mock`` is the
    operator's explicit opt-in to measure those exercises anyway, each on its
    own declared profile; the target's own declared profile is never changed.
    """
    if include_non_mock or target_doc.get("pipeline", {}).get("binding_profile") != _MOCK_PROFILE:
        return list(declared), []
    selected = [info for info in declared if info.binding_profile in (None, _MOCK_PROFILE)]
    skipped = [
        {"name": info.name, "binding_profile": info.binding_profile, "reason": _SKIPPED_NON_MOCK_REASON}
        for info in declared
        if info.binding_profile not in (None, _MOCK_PROFILE)
    ]
    return selected, skipped


def _selection_hash(exercises_hash: str, selected_names: list[str], skipped: list[dict[str, Any]]) -> str:
    """The baseline cache key: the exercises file hash, narrowed by the selected names when some were skipped."""
    if not skipped:
        return exercises_hash
    return f"{exercises_hash}|selected:{','.join(selected_names)}"


def _strict_bool(value: str, name: str) -> bool:
    """Parse a ``true``/``false`` input (case-insensitive); blank means false."""
    normalized = (value or "").strip().lower()
    if normalized in ("", "false"):
        return False
    if normalized == "true":
        return True
    raise DriverError(f"{name} must be 'true' or 'false', got {value!r}")


def _resolve_token_budget(
    token_budget_input: str,
    *,
    target_binding_profile: str,
    target_doc: dict[str, Any],
    baseline_doc: dict[str, Any],
    opted_in_exercises: list[str],
    findings_session: dict[str, Any],
    target_hash: str,
    baseline_hash: str,
    selection_hash: str,
    runs_per_variant: int,
    iteration_cap: int,
) -> tuple[float, str, str]:
    """The session token budget and where it came from: operator, mock default, or derived.

    A blank budget on anything but an all-mock measurement is derived from the findings file's
    last measured costs; with no measurement to derive from the session is refused.
    """
    stated_budget = inputs_mod.token_budget(token_budget_input)
    if stated_budget is not None:
        return (
            stated_budget,
            improver_budget.SOURCE_OPERATOR,
            "stated by the operator",
        )
    if improver_budget.is_all_mock(
        target_doc, baseline_doc, opted_in_exercises, target_binding_profile
    ):
        return (
            improver_budget.MOCK_DEFAULT_TOKEN_BUDGET,
            improver_budget.SOURCE_MOCK_DEFAULT,
            "default for a session measured only on the mock binding",
        )
    findings_doc = findings_mod.load(_findings_path(findings_session))
    baseline_cached = findings_mod.cached_baseline(
        findings_doc, target_hash, baseline_hash=baseline_hash,
        exercises_hash=selection_hash, runs_per_variant=runs_per_variant,
        binding_profile=target_binding_profile,
    ) is not None
    derived, derivation = improver_budget.derive_budget(
        {
            "exercises_hash": selection_hash, "runs_per_variant": runs_per_variant,
            "target_binding_profile": target_binding_profile,
        },
        findings_doc, baseline_cached=baseline_cached, iteration_cap=iteration_cap,
        target_measurement=baseline_hash != target_hash and findings_mod.cached_target_measurement(
            findings_doc, target_hash, selection_hash, runs_per_variant, target_binding_profile
        ) is None,
    )
    if derived is None:
        raise DriverError(
            f"token_budget is required on a real binding: {derivation}; set token_budget explicitly"
        )
    return derived, improver_budget.SOURCE_DERIVED, derivation


def cmd_validate() -> int:
    """Refuse to start unless every precondition holds; else stage the session."""
    inputs = _read_inputs()
    workspace_override = inputs.get("workspace_root", "")
    if workspace_override and not Path(workspace_override).is_dir():
        raise DriverError(f"workspace_root is not an existing directory: {workspace_override}")
    workspace = _workspace_root(override=workspace_override)
    run_id = os.environ["ARTALIZED_RUN_ID"]

    target_pipeline_id = inputs.get("target_pipeline", "")
    if not target_pipeline_id:
        raise DriverError("target_pipeline is required and has no usable default")

    target = _resolve_target(workspace, target_pipeline_id)
    target_path = target.source_path

    review = subprocess.run(
        ["artalized-engine", "review", str(target_path), "--workspace", str(workspace), "--format", "json"],
        capture_output=True, text=True, check=False,
    )
    if review.returncode != 0:
        raise DriverError(
            f"target pipeline {target_pipeline_id!r} failed engine validation:\n{review.stdout}\n{review.stderr}"
        )

    try:
        declared_exercises = exercises_mod.list_exercises(target_path, workspace)
        exercises_hash = exercises_mod.exercises_content_hash(target_path)
    except exercises_mod.ExerciseError as exc:
        raise DriverError(
            f"target pipeline {target_pipeline_id!r} declares no usable exercises: {exc}"
        ) from exc
    if not declared_exercises:
        raise DriverError(
            f"target pipeline {target_pipeline_id!r} declares no exercises; add a "
            f"{exercises_mod.exercises_file_for(target_path).name} (see doc/exercises.md)"
        )

    import yaml

    target_doc = yaml.safe_load(target_path.read_text(encoding="utf-8"))
    target_binding_profile = inputs.get("target_binding_profile", "")
    if target_binding_profile not in _TARGET_BINDING_PROFILES:
        raise DriverError(
            f"target_binding_profile must be blank, 'default' or 'mock', got {target_binding_profile!r}"
        )

    measure_non_mock_exercises = _strict_bool(
        inputs.get("measure_non_mock_exercises", ""), "measure_non_mock_exercises"
    )
    # An explicit target_binding_profile replaces the target's declared profile for
    # every run, so the mock-target skip rule no longer describes what is dispatched.
    selected_exercises, skipped_exercises = _select_exercises(
        target_doc, declared_exercises,
        include_non_mock=measure_non_mock_exercises or bool(target_binding_profile),
    )
    if not selected_exercises:
        skipped_names = ", ".join(
            f"{entry['name']} ({entry['binding_profile']})" for entry in skipped_exercises
        )
        raise DriverError(
            f"target pipeline {target_pipeline_id!r} runs on the mock binding but every exercise "
            f"declares a non-mock binding_profile, so none can be measured: {skipped_names}"
        )
    selected_names = [info.name for info in selected_exercises]
    if _target_has_interactive_nodes(target_doc):
        missing_intent = [
            info.name for info in selected_exercises
            if not info.intent and not _runs_non_interactively(info)
        ]
        if missing_intent:
            raise DriverError(
                "target pipeline has interactive/review nodes; every exercise must declare "
                f"'intent' (missing on: {', '.join(missing_intent)})"
            )

    fixture_preparation = _fixture_preparation_command(
        inputs.get("fixture_preparation", ""), workspace
    )

    iteration_cap = inputs_mod.iteration_cap(inputs.get("iteration_cap", ""))
    runs_per_variant = inputs_mod.runs_per_variant(inputs.get("runs_per_variant", ""))
    regression_tolerance = inputs_mod.non_negative_float(
        inputs.get("regression_tolerance") or str(decide_mod.DEFAULT_REGRESSION_TOLERANCE),
        "regression_tolerance",
    )

    rulebook_path = _resolve_rulebook(workspace, inputs.get("rulebook", ""))
    if not rulebook_path.is_file():
        raise DriverError(f"rulebook file not found: {rulebook_path}")

    baseline_pipeline_input = inputs.get("baseline_pipeline", "")
    baseline = _resolve_target(workspace, baseline_pipeline_input) if baseline_pipeline_input else target
    baseline_pipeline_path = baseline.source_path

    selection_hash = _selection_hash(exercises_hash, selected_names, skipped_exercises)
    opted_in_exercises = [
        info.name for info in selected_exercises
        if measure_non_mock_exercises
        and target_doc.get("pipeline", {}).get("binding_profile") == _MOCK_PROFILE
        and info.binding_profile not in (None, _MOCK_PROFILE)
    ]
    baseline_doc = (
        yaml.safe_load(Path(baseline_pipeline_path).read_text(encoding="utf-8"))
        if baseline_pipeline_input else target_doc
    )
    token_budget, budget_source, budget_derivation = _resolve_token_budget(
        inputs.get("token_budget", ""),
        target_binding_profile=target_binding_profile,
        target_doc=target_doc, baseline_doc=baseline_doc, opted_in_exercises=opted_in_exercises,
        findings_session={
            "target_pack": target.pack, "target_pipeline_id": target.pipeline_id,
            "target_path": str(target_path),
            "workspace_root": str(workspace) if workspace_override else "",
        },
        target_hash=findings_mod.content_hash(target_path),
        baseline_hash=findings_mod.content_hash(baseline_pipeline_path),
        selection_hash=selection_hash, runs_per_variant=runs_per_variant, iteration_cap=iteration_cap,
    )

    session_dir = _session_dir(workspace, run_id)
    scratch_dir = session_dir / "scratch"
    scratch_dir.mkdir(parents=True, exist_ok=True)
    _keep_measured_copies_out_of_git(session_dir.parent)
    scratch_path = scratch_dir / target_path.name
    scratch_path.write_bytes(target_path.read_bytes())
    exercises_mod.place_exercises_sibling(target_path, scratch_path)
    _stage_scratch_siblings(target_path, scratch_path)

    target_hash = findings_mod.content_hash(target_path)

    session = {
        "target_pipeline_id": target.pipeline_id,
        "target_pipeline_ref": target_pipeline_id,
        "target_pack": target.pack,
        "baseline_pack": baseline.pack,
        "baseline_pipeline_id": baseline.pipeline_id,
        "target_path": str(target_path),
        "scratch_path": str(scratch_path),
        "exercise_names": selected_names,
        "skipped_exercises": skipped_exercises,
        "measure_non_mock_exercises": measure_non_mock_exercises,
        "fixture_preparation": fixture_preparation,
        "opted_in_exercises": opted_in_exercises,
        "exercises_hash": selection_hash,
        "rulebook_path": str(rulebook_path),
        "baseline_pipeline_path": str(baseline_pipeline_path),
        "session_dir": str(session_dir),
        "target_hash": target_hash,
        "iteration_cap": iteration_cap,
        "token_budget": token_budget,
        "budget_source": budget_source,
        "budget_derivation": budget_derivation,
        "runs_per_variant": runs_per_variant,
        "regression_tolerance": regression_tolerance,
        "target_binding_profile": target_binding_profile,
        "loop_state": {
            "iteration": 0, "cap": iteration_cap, "budget": token_budget,
            "spent": 0.0, "consecutive_no_keep": 0,
        },
        "hypotheses": [],
        # The content hash of the variant the next hypothesis is measured
        # against -- the original target until a change is kept (bug-025).
        "current_reference_content_hash": target_hash,
        "kept_signatures": [],
        "review": "pending",
        "run_id": run_id,
        "workspace_root": str(workspace) if workspace_override else "",
    }
    _save_session(session_dir, session)

    _write_outputs(
        {
            "session_dir": str(session_dir),
            "scratch_pipeline_path": str(scratch_path),
            "target_path": str(target_path),
            "exercise_names": json.dumps(selected_names),
            "rulebook_path": str(rulebook_path),
            "baseline_pipeline_path": str(baseline_pipeline_path),
            "target_hash": target_hash,
            "runs_per_variant": str(runs_per_variant),
        }
    )
    print(f"validated {target_pipeline_id!r}; session at {session_dir}")
    return 0


def _record_unmeasured_target(session: dict[str, Any], reason: str) -> None:
    session["target_not_measured"] = reason
    print(f"unmodified target not measured: {reason}")


def _measure_unmodified_target(
    session: dict[str, Any], session_dir: Path, findings_doc: dict[str, Any], findings_path: Path, workspace: Path
) -> list[dict[str, Any]] | None:
    """Measure the target itself once, when the baseline is a separate pipeline; its runs or None.

    A hypothesis changes the target, so the target's own runs are what the first one is compared
    with: against another pipeline, a change that makes the target worse could still read as an
    improvement. The runs are cached under the target's content hash. A refused or failed measurement
    is recorded with its reason, and the session goes on with the baseline as its reference.
    """
    profile = _target_binding_profile(session)
    cached = findings_mod.cached_target_measurement(
        findings_doc, session["target_hash"], session["exercises_hash"], session["runs_per_variant"], profile
    )
    if cached is not None:
        return cached
    check = improver_budget.check_step("target", 0, session, findings_doc)
    if not check.allowed:
        _record_unmeasured_target(session, improver_budget.projection_text(check))
        return None
    if not check.bounded:
        improver_budget.record_unbounded(session, check)
    spent_before = improver_budget.ledger_spend(session.get("attempt_ledger", []))
    try:
        runs = _measure_and_record(
            session, session_dir, kind="target", iteration=0,
            pipeline_path=session["target_path"], exercises=_exercise_selection(session),
            runs=session["runs_per_variant"], binding_profile=profile, caller_workspace=workspace,
            live_target_yaml=session["target_path"], rulebook_path=session["rulebook_path"],
            **_pack_arguments(session),
        )
    except measure_mod.IsolationBreached:
        raise
    except measure_mod.MeasurementError as error:
        _record_unmeasured_target(session, _one_line(str(error)))
        return None
    finally:
        session["loop_state"]["spent"] = session["loop_state"].get("spent", 0.0) + (
            improver_budget.ledger_spend(session.get("attempt_ledger", [])) - spent_before
        )
    findings_mod.record_target_measurement(
        findings_doc, session["target_hash"], exercises_hash=session["exercises_hash"],
        runs_per_variant=session["runs_per_variant"], runs=runs, binding_profile=profile,
    )
    findings_mod.save(findings_path, findings_doc)
    return runs


def cmd_baseline() -> int:
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)
    workspace = _workspace_root(session)

    findings_path = _findings_path(session)
    findings_doc = findings_mod.load(findings_path)

    baseline_hash = findings_mod.content_hash(session["baseline_pipeline_path"])
    cached = findings_mod.cached_baseline(
        findings_doc, session["target_hash"], baseline_hash=baseline_hash,
        exercises_hash=session["exercises_hash"], runs_per_variant=session["runs_per_variant"],
        binding_profile=_target_binding_profile(session),
    )
    baseline_refused = False
    if cached is not None:
        runs = cached
    else:
        try:
            _gate_step(session, session_dir, "baseline", 0)
        except BudgetRefused as refusal:
            baseline_refused = True
            runs = []
            print(f"baseline not started: {refusal}")
    if cached is None and not baseline_refused:
        runs = _measure_and_record(
            session, session_dir, kind="baseline", iteration=0,
            pipeline_path=session["baseline_pipeline_path"], exercises=_exercise_selection(session),
            runs=session["runs_per_variant"],
            # The baseline measures on the same profile as every hypothesis
            # (bug-004): the session's target_binding_profile, blank meaning
            # the baseline pipeline's own declared profile.
            binding_profile=_target_binding_profile(session), caller_workspace=workspace,
            live_target_yaml=session["target_path"], rulebook_path=session["rulebook_path"],
            **_pack_arguments(session, baseline=True),
        )
        findings_mod.record_baseline(
            findings_doc, session["target_hash"], baseline_hash=baseline_hash,
            exercises_hash=session["exercises_hash"], runs_per_variant=session["runs_per_variant"],
            runs=runs, binding_profile=_target_binding_profile(session),
        )
        findings_mod.save(findings_path, findings_doc)
        # A fresh (uncached) baseline is a real measurement run and must
        # count against the token budget, same as any hypothesis
        # remeasurement (bug-012) -- a cached reuse spends nothing new.
        session["loop_state"]["spent"] = session["loop_state"].get("spent", 0.0) + sum(
            r["metrics"].get("total_tokens") or 0 for r in runs
        )

    target_runs: list[dict[str, Any]] | None = None
    if not baseline_refused and baseline_hash != findings_mod.content_hash(session["target_path"]):
        target_runs = _measure_unmodified_target(session, session_dir, findings_doc, findings_path, workspace)

    if baseline_refused:
        # An inventory confirmed against zero traces must never be cached in the findings file.
        inventory: dict[str, Any] = {"effects": []}
    else:
        inventory = findings_mod.inventory_for(findings_doc, session["target_hash"])
    if not baseline_refused and (inventory is None or inventory.get("baseline_hash") != baseline_hash):
        inventory = inventory_mod.build_inventory(
            session["baseline_pipeline_path"], runs, workspace,
            exercise=", ".join(session["exercise_names"]),
        )
        inventory["target_hash"] = session["target_hash"]
        inventory["baseline_hash"] = baseline_hash
        findings_mod.record_inventory(findings_doc, session["target_hash"], inventory)
        findings_mod.save(findings_path, findings_doc)
    inventory_path = session_dir / "inventory.json"
    inventory_path.write_text(json.dumps(inventory, indent=2), encoding="utf-8")
    session["inventory_path"] = str(inventory_path)

    baseline_path = session_dir / "baseline.json"
    baseline_path.write_text(json.dumps(runs, indent=2), encoding="utf-8")
    session["baseline_path"] = str(baseline_path)

    # `current_reference_*` is the comparison reference `decide` actually
    # measures a hypothesis against -- the previous *kept* variant once one
    # exists, or the target as it stands until then (bug-002): the baseline when
    # they are the same pipeline, the target's own runs when the baseline is
    # another one. Track its failed checks
    # alongside it so a reverted hypothesis can restore `last_failed_checks`
    # to the state of what the scratch pipeline was actually reverted back
    # to, rather than staying stuck on the reverted variant's own failures
    # (bug-005).
    reference_runs, reference_path, reference_pipeline = (
        runs, baseline_path, session["baseline_pipeline_path"]
    )
    if target_runs is not None:
        reference_runs, reference_path, reference_pipeline = (
            target_runs, session_dir / "target.json", session["target_path"]
        )
        reference_path.write_text(json.dumps(target_runs, indent=2), encoding="utf-8")
        session["target_runs_path"] = str(reference_path)
    session["current_reference_path"] = str(reference_path)
    session["current_reference_pipeline_path"] = str(reference_pipeline)
    reference_failed_checks = sorted({c for run in reference_runs for c in run.get("failed_checks", [])})
    session["current_reference_failed_checks"] = reference_failed_checks
    session["last_failed_checks"] = reference_failed_checks
    session["baseline_cross_medians"] = _cross_medians(runs)
    session["usage_analysis"] = usage_mod.variant_usage([run.get("usage") for run in reference_runs])
    # Until a change is kept, the final pipeline is the target as it stands.
    session["final_cross_medians"] = _cross_medians(reference_runs)
    session["baseline_medians"] = {}
    session["final_medians"] = {}
    session["last_measurement_summary"] = {
        "passed": all(run.get("passed") for run in reference_runs),
        "failed_checks": reference_failed_checks,
    }
    _save_session(session_dir, session)

    _write_outputs({"baseline_path": str(baseline_path)})
    if not baseline_refused:
        print(f"baseline measured: {len(runs)} run(s)")
    return 0


SKIP_ALREADY_REVERTED = "already reverted in an earlier session"
SKIP_ALREADY_KEPT = "already kept earlier in this session"


def _reference_content_hash(session: dict[str, Any]) -> str:
    """Content hash of the variant the next hypothesis is measured against (bug-025)."""
    return session.get("current_reference_content_hash", session["target_hash"])


def _skip_reason(session: dict[str, Any], findings_doc: dict[str, Any], signature: str) -> str | None:
    """Why this hypothesis needs no remeasurement, or None when it must be measured.

    A re-proposal of a hypothesis this session already kept is redundant, not
    a failed attempt: it is skipped and never recorded as a revert, so it
    cannot poison the hypothesis for a later session (bug-025).
    """
    if signature in session.get("kept_signatures", []):
        return SKIP_ALREADY_KEPT
    reverted = findings_mod.reverted_signatures(findings_doc, _reference_content_hash(session))
    if decide_mod.is_known_reverted(signature, reverted):
        return SKIP_ALREADY_REVERTED
    return None


def _read_proposal_diff(diff_path: str) -> str:
    """Return the diff `apply_proposal` wrote, or an empty string when none was named."""
    diff_text = ""
    if diff_path:
        diff_text = Path(diff_path).read_text(encoding="utf-8")
    return diff_text


def _one_line(text: str) -> str:
    """Collapse whitespace so a multi-line engine error reads as one clause in a report row."""
    return " ".join(text.split())


def _record_harness_fallback(
    session: dict[str, Any], iteration: int, target_nodes: list[str], error: Exception
) -> None:
    """Record that no touched-nodes harness could be measured, so this iteration measures the whole target.

    The reason is the engine's refusal text, or the harness generator's own. The hypothesis record and the
    closing report read it back, so the larger cost of a whole-target
    measurement is never presented as a harness figure.
    """
    reason = str(error).strip()
    session.setdefault("harness_fallbacks", []).append(
        {"iteration": iteration, "target_nodes": target_nodes, "reason": reason}
    )
    print(
        f"touched-nodes harness refused by the engine ({reason}); "
        "measuring the whole target for this iteration instead",
        file=sys.stderr,
    )


def _measure_touched_nodes(
    session: dict[str, Any], session_dir: Path, workspace: Path,
    target_nodes: list[str], attempt_iteration: int,
) -> tuple[list[dict[str, Any]], str]:
    """Measure the touched nodes through a replay harness; return (after runs, before-runs file path).

    Raises ``MeasurementRejected`` when no harness can be measured and nothing was
    spent (the engine refuses it before any run starts, the recorded baseline run
    is gone, or the generator cannot build it); the caller then falls back to a
    whole-target measurement.
    """
    # Harness path: replay every other node's output from the original
    # baseline run and re-execute only the touched nodes. Comparing a
    # harnessed hypothesis against the whole-target baseline is
    # apples-to-oranges (a subset of nodes vs. all of them, replayed
    # upstreams with no usage vs. real ones); instead build a matching
    # harness of the *current reference* variant (the previous kept
    # change, or the baseline pipeline until one exists) over the same
    # node selection and the same recorded run, and measure both, so
    # `decide` compares harness against harness (bug-003).
    #
    # A baseline that is another pipeline (the skill a pipeline was made from) has none of the
    # target's nodes, so then the target's own runs are the ones to replay.
    recorded_runs_path = session.get("target_runs_path") or session["baseline_path"]
    baseline_runs = json.loads(Path(recorded_runs_path).read_text(encoding="utf-8"))
    baseline_run_id = baseline_runs[0]["run_id"] if baseline_runs else None
    baseline_workspace = baseline_runs[0]["workspace"] if baseline_runs else None
    if not baseline_run_id or not baseline_workspace:
        raise DriverError("no baseline run available to replay for a harnessed remeasurement")
    state_db = Path(baseline_workspace) / ".artalized" / "exercise-state.db"
    if not state_db.is_file():
        raise measure_mod.MeasurementRejected(
            f"the baseline run's state database is gone ({state_db.name} under {baseline_workspace}), "
            "so no upstream output can be replayed"
        )
    # The harness replays the outputs recorded by this one exercise run,
    # so harnessed measurements run only that exercise.
    harness_selection = _exercise_selection(session, [baseline_runs[0]["exercise"]])

    reference_pipeline_path = session.get(
        "current_reference_pipeline_path", session["baseline_pipeline_path"]
    )
    after_harness_path = session_dir / "harness_after.yaml"
    before_harness_path = session_dir / "harness_before.yaml"
    for target_yaml_path, out_path in (
        (session["scratch_path"], after_harness_path),
        (reference_pipeline_path, before_harness_path),
    ):
        returncode = harness_mod.main(
            [
                "--target", str(target_yaml_path), "--nodes", ",".join(target_nodes),
                "--state-db", str(state_db), "--run-id", str(baseline_run_id),
                "--out", str(out_path),
            ]
        )
        if returncode != 0:
            # The generator printed its reason (an unknown node, or an upstream the
            # recorded exercise run never executed); nothing was spent.
            raise measure_mod.MeasurementRejected(
                f"harness generation failed for {Path(target_yaml_path).name} "
                f"over the nodes {', '.join(target_nodes)} (no recorded output to replay, or an unknown node)"
            )

    # `build_harness` names its replay-payload directory after the
    # *measured* pipeline's own id (``<id>--harness.replay``), written
    # next to the harness YAML (`session_dir`) regardless of the `--out`
    # filename -- both harnesses replay the same recorded run and node
    # selection, so this glob finds exactly one directory shared by both.
    replay_dirs = list(session_dir.glob("*.replay"))
    replay_dir = replay_dirs[0] if replay_dirs else None

    _gate_step(session, session_dir, "harness_before", attempt_iteration)
    before_runs_harness_dicts = _measure_and_record(
        session, session_dir, kind="harness_before", iteration=attempt_iteration,
        pipeline_path=str(before_harness_path), exercises=harness_selection,
        runs=session["runs_per_variant"], binding_profile=_target_binding_profile(session), caller_workspace=workspace,
        live_target_yaml=session["target_path"], replay_dir=replay_dir,
        skip_exercise_checks=True, **_pack_arguments(session),
    )
    before_path = session_dir / _HARNESS_BEFORE_NAME
    before_path.write_text(json.dumps(before_runs_harness_dicts, indent=2), encoding="utf-8")
    before_path_output = str(before_path)
    measure_target = str(after_harness_path)

    # The before-harness runs execute the reference variant's touched
    # nodes for real (agent nodes among them are real spend), and are
    # never otherwise summed anywhere -- only the after-harness runs'
    # tokens reach `decide`'s `tokens_spent`, undercounting the budget
    # by roughly half every harnessed iteration (bug-018, the same class
    # of gap bug-012 fixed for the baseline and propose).
    session["loop_state"]["spent"] = session["loop_state"].get("spent", 0.0) + sum(
        r["metrics"].get("total_tokens") or 0 for r in before_runs_harness_dicts
    )

    _gate_step(session, session_dir, "harness_after", attempt_iteration)
    after_runs = _measure_and_record(
        session, session_dir, kind="harness_after", iteration=attempt_iteration,
        pipeline_path=measure_target, exercises=harness_selection,
        runs=session["runs_per_variant"], binding_profile=_target_binding_profile(session), caller_workspace=workspace,
        live_target_yaml=session["target_path"], replay_dir=replay_dir,
        skip_exercise_checks=True, rulebook_path=session["rulebook_path"],
        **_pack_arguments(session),
    )
    return after_runs, before_path_output


def cmd_measure() -> int:
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)
    workspace = _workspace_root(session)

    findings_path = _findings_path(session)
    findings_doc = findings_mod.load(findings_path)

    category = inputs.get("category", "improve")
    change_summary = inputs.get("change_summary", "")
    diff_text = _read_proposal_diff(inputs.get("diff_path", ""))
    signature = findings_mod.hypothesis_signature(category, change_summary, diff_text)

    after_path = session_dir / "after.json"
    if session.get("budget_refusal"):
        # A refused baseline: nothing is measured against it, and `decide` stops with the budget reason.
        _write_skipped_measure_outputs(after_path, signature)
        print("hypothesis not measured: the token budget stopped the session")
        return 0
    skip_reason = _skip_reason(session, findings_doc, signature)
    if skip_reason is not None:
        _write_skipped_measure_outputs(after_path, signature)
        print(f"{skip_reason} -- skipped remeasurement")
        return 0

    target_nodes = json.loads(inputs.get("target_nodes") or "[]")
    # `decide` increments the loop iteration, so this attempt is the next one.
    attempt_iteration = session["loop_state"].get("iteration", 0) + 1
    session["last_target_nodes"] = target_nodes
    session["last_touched_nodes"] = target_nodes

    before_path_output = ""
    after_runs: list[dict[str, Any]] | None = None
    if target_nodes:
        try:
            after_runs, before_path_output = _measure_touched_nodes(
                session, session_dir, workspace, target_nodes, attempt_iteration
            )
        except BudgetRefused as refusal:
            _write_skipped_measure_outputs(after_path, signature)
            print(f"hypothesis not measured: {refusal}")
            return 0
        except measure_mod.MeasurementRejected as error:
            _record_harness_fallback(session, attempt_iteration, target_nodes, error)
            target_nodes = []
            before_path_output = ""
            # Only the scope of the measurement widens; the change still touches the same nodes.
            session["last_target_nodes"] = []
    if after_runs is None:
        try:
            _gate_step(session, session_dir, "hypothesis", attempt_iteration)
        except BudgetRefused as refusal:
            _write_skipped_measure_outputs(after_path, signature)
            print(f"hypothesis not measured: {refusal}")
            return 0
        after_runs = _measure_and_record(
            session, session_dir, kind="hypothesis", iteration=attempt_iteration,
            pipeline_path=session["scratch_path"], exercises=_exercise_selection(session),
            runs=session["runs_per_variant"], binding_profile=_target_binding_profile(session), caller_workspace=workspace,
            live_target_yaml=session["target_path"], rulebook_path=session["rulebook_path"],
            **_pack_arguments(session),
        )
    after_path.write_text(json.dumps(after_runs, indent=2), encoding="utf-8")

    # Feed the next `context` step: whether to propose a fix next, and a
    # short summary of the last measurement for the propose agent's prompt.
    all_failed_checks = sorted({c for run in after_runs for c in run.get("failed_checks", [])})
    session["last_failed_checks"] = all_failed_checks
    session["usage_analysis"] = usage_mod.variant_usage([run.get("usage") for run in after_runs])
    session["last_measurement_summary"] = {
        "passed": all(run.get("passed") for run in after_runs),
        "failed_checks": all_failed_checks,
    }
    _save_session(session_dir, session)

    _write_outputs(
        {
            "after_path": str(after_path), "signature": signature, "skipped": "false",
            "before_path": before_path_output,
        }
    )
    print(f"measured {len(after_runs)} run(s) for category {category!r}")
    return 0


def cmd_decide() -> int:
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)

    category = inputs.get("category", "improve")
    signature = inputs["signature"]
    entry_refusal = session.get("budget_refusal")
    skipped = inputs.get("skipped") == "true" or entry_refusal is not None

    findings_path = _findings_path(session)
    findings_doc = findings_mod.load(findings_path)
    reference_hash = _reference_content_hash(session)
    reverted = findings_mod.reverted_signatures(findings_doc, reference_hash)

    # `before_path` (set by a harnessed `measure`) or the running session's
    # `current_reference_path` -- the previous *kept* variant's own
    # measurement, or the baseline until one exists -- is what a hypothesis
    # is actually compared against, never the original whole-target
    # baseline unconditionally: comparing every hypothesis against the
    # original baseline let a cumulative regression across kept changes
    # read as "kept" every time (bug-002).
    before_path_input = inputs.get("before_path", "")
    is_harnessed = bool(before_path_input)
    reference_path = before_path_input or session["current_reference_path"]
    before_runs: list[dict[str, Any]] = []
    after_runs: list[dict[str, Any]] = []
    tokens_spent = 0.0
    confirmation_missing: list[str] = []
    offloaded_nodes = _offloaded_agent_nodes(session) if category == "offload" else []
    if entry_refusal is not None:
        # A step was refused before it started: nothing was measured, so there is nothing to judge.
        verdict = decide_mod.Verdict("skipped", improver_budget.refusal_reason(entry_refusal), None, None)
    elif skipped:
        if signature in session.get("kept_signatures", []):
            verdict = decide_mod.Verdict("skipped", SKIP_ALREADY_KEPT, None, None)
        else:
            verdict = decide_mod.Verdict("reverted", SKIP_ALREADY_REVERTED, None, None)
    else:
        before_runs = json.loads(Path(reference_path).read_text(encoding="utf-8"))
        after_runs = json.loads(Path(inputs["after_path"]).read_text(encoding="utf-8"))
        tolerance = session.get("regression_tolerance", decide_mod.DEFAULT_REGRESSION_TOLERANCE)
        missing_effects: list[str] = []
        if category == "offload":
            missing_effects = sorted(
                set(session.get("last_precheck_missing", []))
                | (set() if is_harnessed else set(_missing_effects(session, after_runs)))
            )
        verdict = decide_mod.decide(
            category, before_runs, after_runs, signature, reverted, tolerance,
            offloaded_nodes=offloaded_nodes, missing_effects=missing_effects,
        )
        # The harness `after_runs`' own real token spend (the touched nodes
        # ran for real) is always counted, whether or not `after_runs` is
        # later replaced below by a whole-target confirmation for storage.
        tokens_spent = sum(r["metrics"].get("total_tokens") or 0 for r in after_runs)

        if is_harnessed and verdict.verdict == "kept":
            # A harnessed measurement skips exercise checks entirely (only a
            # subset of nodes ran), so the metric-only verdict above never
            # evaluates whether the change actually breaks a downstream
            # exercise check; it was also being stored as-is for the *next*
            # hypothesis's comparison reference, comparing a harness subset
            # against a future whole-target run (bug-017). Confirm a
            # harnessed keep with one real whole-target measurement before
            # finalizing it, and -- if it passes -- use that whole-target
            # measurement as the stored reference/after_runs instead of the
            # harness subset (bug-016, bug-017).
            try:
                _gate_step(session, session_dir, "confirmation", session["loop_state"].get("iteration", 0) + 1)
                confirm_runs, confirmation_tokens = _confirm_harnessed_keep(session)
            except BudgetRefused:
                # `skipped` is never written to the findings file as a hypothesis, so an unconfirmed
                # change cannot poison later sessions as a revert; being not `kept`, the scratch YAML is restored.
                confirm_runs, confirmation_tokens = None, 0.0
                verdict = decide_mod.Verdict(
                    "skipped",
                    "harnessed keep not confirmed: whole-target confirmation refused by the token budget",
                    verdict.before_median, verdict.after_median, verdict.guards,
                )
            tokens_spent += confirmation_tokens
            confirm_guard_verdict = (
                decide_mod.rule_guard_verdict(confirm_runs) if confirm_runs is not None else None
            )
            if confirm_runs is None:
                pass  # refused above: the verdict is already `skipped`
            elif confirm_guard_verdict is not None:
                verdict = confirm_guard_verdict
            elif not all(run.get("passed") for run in confirm_runs):
                failed = sorted({c for run in confirm_runs for c in run.get("failed_checks", [])})
                verdict = decide_mod.Verdict(
                    "reverted",
                    f"whole-target exercise confirmation failed: {', '.join(failed) or 'run did not complete'}",
                    verdict.before_median, verdict.after_median, verdict.guards,
                )
            else:
                # The stored reference and the report's headline figure both
                # move to the whole-target confirmation (bug-017); the
                # verdict's own `after_median` must move with them, or the
                # report keeps printing the harness-subset median next to a
                # whole-target baseline -- an apples-to-oranges figure that
                # is systematically smaller for cost/tokens since replayed
                # upstream nodes spend nothing (bug-021). `before_median`
                # must move to the same whole-target scope too -- leaving it
                # at the harness-subset figure paired a harness before with
                # a whole-target after in the per-hypothesis report row,
                # which can read as a regression even though the change was
                # kept (bug-022). Recompute it from the whole-target
                # reference this hypothesis actually started from, and fold
                # the harness-scoped comparison into the reason string so
                # the printed figures and the reason's own numbers agree.
                # The durable findings-file record's `before` runs move to
                # the same whole-target reference as its `after` runs, so a
                # later session never compares a harness-subset `before`
                # against a whole-target `after` (bug-024).
                harness_before_median = verdict.before_median
                harness_after_median = verdict.after_median
                whole_target_before_runs = json.loads(
                    Path(session["current_reference_path"]).read_text(encoding="utf-8")
                )
                whole_target_before_median = decide_mod.metric_for(
                    category, whole_target_before_runs, offloaded_nodes
                )
                whole_target_after_median = decide_mod.metric_for(category, confirm_runs, offloaded_nodes)
                before_runs = whole_target_before_runs
                after_runs = confirm_runs
                # Whole-target behaviour confirmation: the same deterministic
                # precheck the evaluate step uses, no second agent call.
                confirmation_missing = _missing_effects(session, confirm_runs)
                # The tolerance guard re-runs on the whole-target runs: a harness subset
                # can hide a tokens or wall-clock regression in the replayed nodes.
                whole_target_guards = decide_mod.guard_regressions(
                    category, whole_target_before_runs, confirm_runs, tolerance
                )
                regressed = [m for m, guard in whole_target_guards.items() if not guard["within"]]
                reason = (
                    f"median {category} improved on harness "
                    f"({harness_before_median} -> {harness_after_median}); "
                    f"confirmed on whole target ({whole_target_before_median} -> {whole_target_after_median})"
                )
                if whole_target_guards:
                    reason += f"; {decide_mod.guards_text(whole_target_guards, tolerance)}"
                verdict = decide_mod.Verdict(
                    "reverted" if regressed else verdict.verdict,
                    f"{reason}; {', '.join(regressed)} regressed on whole target" if regressed else reason,
                    whole_target_before_median,
                    whole_target_after_median,
                    whole_target_guards,
                )
                if category == "offload":
                    # The tool-call and token rule is re-judged on the whole target,
                    # not only the tolerance guards.
                    verdict = decide_mod.decide(
                        category, whole_target_before_runs, confirm_runs, signature, reverted, tolerance,
                        offloaded_nodes=offloaded_nodes,
                        missing_effects=sorted(set(confirmation_missing) | set(session.get("last_precheck_missing", []))),
                    )
                    if verdict.verdict == "reverted":
                        verdict = decide_mod.Verdict(
                            "reverted", f"whole-target confirmation: {verdict.reason}",
                            verdict.before_median, verdict.after_median, verdict.guards,
                        )
                if confirmation_missing and verdict.verdict == "kept":
                    verdict = decide_mod.Verdict(
                        "reverted",
                        f"whole-target behaviour confirmation failed: missing effects "
                        f"{', '.join(confirmation_missing)}; metrics: {verdict.reason}",
                        verdict.before_median, verdict.after_median, verdict.guards,
                    )

    evaluation = _evaluation_record(inputs, session)
    if not skipped:
        verdict = _apply_evaluation_gate(verdict, evaluation, session)
    # Evaluation tokens are real spend against the token budget (AC-003), charged
    # from the improver run's own node_runs row for `evaluate`; they never enter
    # the before/after run metrics or the medians.
    tokens_spent += _charge_evaluate_tokens(session)

    loop_state = decide_mod.LoopState.from_dict(session["loop_state"])
    continue_loop, stop_reason = decide_mod.next_state(loop_state, verdict, tokens_spent)
    if session.get("budget_refusal"):
        continue_loop = False
        stop_reason = improver_budget.refusal_reason(session["budget_refusal"])
    session["loop_state"] = loop_state.to_dict()
    _set_attempt_verdict(session, loop_state.iteration, verdict.verdict)

    # The report's headline before/after figures (bug-008), tracked
    # per-category (bug-020): a single scalar `baseline_median`/
    # `final_median` mixed medians across categories -- e.g. a `cost`
    # baseline overwritten in the headline by a later `rulebook` verdict's
    # violation count -- printing a meaningless before/after pair.
    # `baseline_medians[category]` is the true original baseline's own
    # median for that category, recorded once ("fix" has no comparable
    # median -- every run either passes or fails); `final_medians[category]`
    # tracks that category's latest *kept* variant median.
    if not skipped and category != "fix":
        baseline_medians = session.setdefault("baseline_medians", {})
        if category not in baseline_medians:
            original_baseline_runs = json.loads(Path(session["baseline_path"]).read_text(encoding="utf-8"))
            try:
                baseline_medians[category] = decide_mod.metric_for(category, original_baseline_runs, offloaded_nodes)
            except ValueError:
                baseline_medians[category] = None  # cached baseline predates wall-clock recording
    if verdict.verdict == "kept" and category != "fix":
        session.setdefault("final_medians", {})[category] = verdict.after_median

    harness_fallback = next(
        (f for f in session.get("harness_fallbacks", []) if f["iteration"] == loop_state.iteration), None
    )
    if harness_fallback is not None:
        verdict = decide_mod.Verdict(
            verdict.verdict,
            f"{verdict.reason}; measured on the whole target, not the touched nodes "
            f"({', '.join(harness_fallback['target_nodes'])}): the engine refused the touched-nodes "
            f"harness ({_one_line(harness_fallback['reason'])})",
            verdict.before_median, verdict.after_median, verdict.guards,
        )

    # A re-proposal of a hypothesis already kept this session is not an
    # attempt at all: it is reported for this session but never written to
    # the findings file, where it could only read as a revert (bug-025).
    if verdict.verdict != "skipped":
        hypothesis_id = f"h{len(session['hypotheses']) + 1}"
        findings_mod.record_hypothesis(
            findings_doc, session["target_hash"], hypothesis_id=hypothesis_id,
            iteration=loop_state.iteration, category=category,
            change_summary=inputs.get("change_summary", ""), signature=signature,
            reference_hash=reference_hash, before=before_runs, after=after_runs,
            verdict=verdict.verdict, reason=verdict.reason, session=session["run_id"],
            measured=not skipped, guards=verdict.guards, evaluation=evaluation,
            harness_fallback=harness_fallback, rationale=inputs.get("rationale", ""),
            # The scratch pipeline is only restored after a revert below, so it still is the variant.
            variant_hash=findings_mod.content_hash(session["scratch_path"]),
        )
        findings_mod.save(findings_path, findings_doc)

    session["hypotheses"].append(
        {
            "iteration": loop_state.iteration, "category": category,
            "summary": inputs.get("change_summary", ""),
            "before_median": verdict.before_median, "after_median": verdict.after_median,
            "verdict": verdict.verdict, "reason": verdict.reason,
            "tokens_median": _median_pair_text(before_runs, after_runs, "tokens"),
            "wall_clock_median": _median_pair_text(before_runs, after_runs, "wall_clock"),
            "evaluation": evaluation,
        }
    )
    if verdict.verdict != "kept":
        # Restore the scratch YAML from the last kept snapshot, or the
        # original target if nothing has been kept yet this session.
        # Sorted numerically by iteration number, not lexicographically --
        # a string sort would restore "10.yaml" ahead of "2.yaml" once the
        # session passes iteration 9 (bug-011).
        kept_dir = session_dir / "kept"
        kept_snapshots = (
            sorted(kept_dir.glob("*.yaml"), key=lambda p: int(p.stem)) if kept_dir.is_dir() else []
        )
        restore_from = kept_snapshots[-1] if kept_snapshots else Path(session["target_path"])
        Path(session["scratch_path"]).write_bytes(restore_from.read_bytes())
        # Reset to the state of what the scratch pipeline was actually
        # reverted back to -- the reverted hypothesis's own failures must
        # not leak into the next iteration's fix/improve mode decision
        # (bug-005).
        session["last_failed_checks"] = session.get("current_reference_failed_checks", [])
        session["last_measurement_summary"] = {
            "passed": not session["last_failed_checks"],
            "failed_checks": session["last_failed_checks"],
        }
    else:
        kept_dir = session_dir / "kept"
        kept_dir.mkdir(parents=True, exist_ok=True)
        snapshot_path = kept_dir / f"{loop_state.iteration}.yaml"
        snapshot_path.write_bytes(Path(session["scratch_path"]).read_bytes())

        # This kept variant becomes the new comparison reference for the
        # *next* hypothesis (bug-002), tracked alongside the pipeline YAML
        # a harnessed remeasurement needs (bug-003) and this variant's own
        # failed checks (bug-005).
        after_path_copy = session_dir / f"reference-{loop_state.iteration}.json"
        after_path_copy.write_text(json.dumps(after_runs, indent=2), encoding="utf-8")
        session["current_reference_path"] = str(after_path_copy)
        session["current_reference_pipeline_path"] = str(snapshot_path)
        session["current_reference_failed_checks"] = sorted(
            {c for run in after_runs for c in run.get("failed_checks", [])}
        )
        # Later verdicts belong to this kept variant's content, not the
        # session-start target's (bug-025).
        session["current_reference_content_hash"] = findings_mod.content_hash(snapshot_path)
        session.setdefault("kept_signatures", []).append(signature)
        session["final_cross_medians"] = _cross_medians(after_runs)

    if not continue_loop:
        session["stop_reason"] = stop_reason
    _save_session(session_dir, session)

    continue_state = "continue" if continue_loop else "stop"
    _write_outputs({"verdict": verdict.verdict, "stop_reason": stop_reason or "", "continue_state": continue_state})
    print(continue_state)
    return 0


def _offloaded_agent_nodes(session: dict[str, Any]) -> list[str]:
    """The agent nodes that the change takes work from; the new script node is excluded.

    A touched node counts when it is an agent node before or after the change, so one that the change
    replaces with a script counts too. A proposal that names none of them is judged on every agent node.
    """
    import yaml

    agent_nodes: list[str] = []
    for pipeline_path in (session["scratch_path"], session["target_path"]):
        doc = yaml.safe_load(Path(pipeline_path).read_text(encoding="utf-8")) or {}
        nodes = (doc.get("pipeline") or {}).get("nodes") or {}
        agent_nodes += [
            node_id for node_id, node in nodes.items()
            if node_id not in agent_nodes and isinstance(node, dict) and node.get("type") in (None, "agent")
        ]
    touched = session.get("last_touched_nodes") or session.get("last_target_nodes") or []
    return [node_id for node_id in touched if node_id in agent_nodes] or agent_nodes


def _missing_effects(session: dict[str, Any], runs: list[dict[str, Any]]) -> list[str]:
    """Confirmed inventory effects absent from any of the given whole-target runs."""
    inventory_path = session.get("inventory_path")
    if not inventory_path or not Path(inventory_path).is_file():
        return []
    inventory = json.loads(Path(inventory_path).read_text(encoding="utf-8"))
    traces = [run["trace"] for run in runs if run.get("trace") is not None]
    return inventory_mod.precheck_effects(inventory.get("effects", []), traces)["missing"]


def _evaluation_record(inputs: dict[str, str], session: dict[str, Any]) -> dict[str, Any] | None:
    """The blind evaluation's outcome as recorded on the hypothesis, or None when no evaluate ran."""
    if "evaluation_overall" not in inputs:
        return None
    try:
        effects = json.loads(inputs.get("evaluation_effects") or "[]")
    except json.JSONDecodeError:
        effects = []
    return {
        "overall": inputs.get("evaluation_overall", ""),
        "high_level": inputs.get("high_level_verdict", ""),
        "reason": inputs.get("evaluation_reason", ""),
        "effects": effects,
        "overlap": session.get("last_overlap"),
    }


def _apply_evaluation_gate(
    verdict: decide_mod.Verdict, evaluation: dict[str, Any] | None, session: dict[str, Any]
) -> decide_mod.Verdict:
    """Revert a variant judged degraded at either level, even when the metrics improved.

    A non-skipped measurement whose evaluation is anything but ok/achieved fails
    closed: ``not_evaluated`` is only valid for a skipped measurement.
    """
    if evaluation is None:
        return verdict
    degraded = evaluation["overall"] == "degraded" or evaluation["high_level"] == "degraded"
    unevaluated = evaluation["overall"] != "ok" or evaluation["high_level"] != "achieved"
    if not degraded and not unevaluated:
        return verdict
    reason = evaluation["reason"] or "no evaluation reason given"
    if not degraded:
        reason = f"not evaluated on a measured run (failing closed): {reason}"
    offending = sorted(
        {item.get("id") for item in evaluation["effects"] if item.get("status") in ("missing", "changed")}
        | set(session.get("last_precheck_missing", []))
    )
    if offending:
        reason += f" [effects: {', '.join(str(item) for item in offending)}]"
    return decide_mod.Verdict(
        "reverted", f"evaluation: {reason}; metrics: {verdict.reason}",
        verdict.before_median, verdict.after_median, verdict.guards,
    )


def _record_uncharged(session: dict[str, Any], node: str) -> None:
    """Note that an agent node's own usage could not be charged to the session.

    The engine hands a script node `ARTALIZED_RUN_ID` but not `ARTALIZED_DB_PATH`: the state
    database is shared by every workspace, so it is not exposed to a script node. Under a server
    run the improver therefore cannot read the `propose` and `evaluate` agents' usage, and the
    report says so rather than printing a zero.
    """
    uncharged = session.setdefault("uncharged_spend", [])
    if node not in uncharged:
        uncharged.append(node)


def _charge_evaluate_tokens(session: dict[str, Any]) -> float:
    """Charge `evaluate` attempts not yet charged to the ledger; return the new tokens."""
    db_path = os.environ.get("ARTALIZED_DB_PATH")
    run_id = os.environ.get("ARTALIZED_RUN_ID")
    if not (db_path and run_id):
        _record_uncharged(session, "evaluate")
        return 0.0
    new_tokens, max_attempt = _node_usage_tokens(
        Path(db_path), run_id, "evaluate", session.get("evaluate_charged_attempt", 0)
    )
    if new_tokens:
        session.setdefault("attempt_ledger", []).append(
            {
                "kind": "evaluate", "iteration": session["loop_state"].get("iteration", 0) + 1,
                "run_id": run_id, "status": None, "passed": None, "tokens": new_tokens,
                "cost": None, "wall_clock_seconds": None, "verdict": None,
            }
        )
    session["evaluate_charged_attempt"] = max_attempt
    return new_tokens


def _evaluation_baseline(session: dict[str, Any], session_dir: Path, touched: list[str]) -> Path:
    """The runs a variant's traces are judged beside: of the same nodes when only those ran."""
    harness_before = session_dir / _HARNESS_BEFORE_NAME
    return harness_before if touched and harness_before.is_file() else Path(session["baseline_path"])


def _inventory_of(inventory: dict[str, Any], touched: list[str]) -> dict[str, Any]:
    """The inventory without the effects of nodes that a harnessed measurement never ran."""
    if not touched:
        return inventory
    effects = [effect for effect in inventory.get("effects", []) if effect.get("node") in touched]
    return {**inventory, "effects": effects}


def cmd_evaluate_prepare() -> int:
    """Bundle inventory, variant and baseline traces, overlap and a deterministic precheck.

    Deliberately blind: it never sees the proposal (change summary, category, diff).
    A harnessed measurement ran only a node subset, so its evidence is marked
    ``scope: harness``, holds only the effects of the touched nodes and is set
    beside the runs of those same nodes before the change; ``decide`` re-checks
    the whole target after its confirmation run.
    """
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)
    skipped = inputs.get("skipped") == "true"
    iteration = session["loop_state"].get("iteration", 0) + 1
    evidence_path = session_dir / f"evidence-{iteration}.json"
    exercise_label = ", ".join(session.get("exercise_names") or []) or "default"
    inventory: dict[str, Any] = {"effects": []}
    if session.get("inventory_path") and Path(session["inventory_path"]).is_file():
        inventory = json.loads(Path(session["inventory_path"]).read_text(encoding="utf-8"))
        exercise_label = inventory.get("exercise", exercise_label)

    session["last_overlap"] = None
    session["last_precheck_missing"] = []
    if skipped:
        evidence = {"skipped": True, "precheck": "skipped", "exercise": exercise_label, "inventory": inventory}
        precheck_text = "skipped"
    else:
        variant_runs = json.loads(Path(inputs["after_path"]).read_text(encoding="utf-8"))
        touched = session.get("last_target_nodes") or []
        baseline_runs = json.loads(_evaluation_baseline(session, session_dir, touched).read_text(encoding="utf-8"))
        variant_traces = [run["trace"] for run in variant_runs if run.get("trace") is not None]
        baseline_traces = [run["trace"] for run in baseline_runs if run.get("trace") is not None]
        scope_nodes = touched if touched else None
        overlap = overlap_mod.output_overlap(
            baseline_runs, variant_runs, overlap_mod.varying_output_keys(inventory.get("effects", []))
        )
        precheck = inventory_mod.precheck_effects(inventory.get("effects", []), variant_traces, scope_nodes)
        precheck["missing_effects"] = ", ".join(precheck["missing"])
        # JSON text so the blind agent (and the mock's content branches) can read the starting line.
        precheck_text = json.dumps(precheck)
        evidence = {
            "scope": "harness" if touched else "target", "exercise": exercise_label,
            "inventory": _inventory_of(inventory, touched), "variant_traces": variant_traces,
            "baseline_traces": baseline_traces, "overlap": overlap, "precheck": precheck,
        }
        session["last_overlap"] = overlap
        session["last_precheck_missing"] = precheck["missing"]
    evidence_path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    _save_session(session_dir, session)

    _write_outputs(
        {
            "evidence_path": str(evidence_path),
            "skill_purpose": session.get("skill_purpose")
            or f"Achieve the stated purpose of pipeline {Path(session['target_path']).stem}.",
            "exercise": exercise_label,
            "precheck": precheck_text,
        }
    )
    print(f"evaluation evidence prepared: {evidence_path.name}")
    return 0


def cmd_context() -> int:
    """Derive the propose agent's mode/history inputs from the running session."""
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)

    findings_path = _findings_path(session)
    findings_doc = findings_mod.load(findings_path)

    last_failed_checks = session.get("last_failed_checks") or []
    mode = "fix" if last_failed_checks else "improve"

    reverted_summaries = findings_mod.reverted_summaries(findings_doc, _reference_content_hash(session))
    kept_summaries = [h["summary"] for h in session.get("hypotheses", []) if h.get("verdict") == "kept"]

    _write_outputs(
        {
            "propose_mode": mode,
            "last_measurement": json.dumps(session.get("last_measurement_summary", {})),
            "failed_checks": json.dumps(last_failed_checks),
            "reverted_hypotheses": json.dumps(reverted_summaries),
            "kept_so_far": json.dumps(kept_summaries),
            "usage_analysis": json.dumps(session.get("usage_analysis") or {}),
        }
    )
    print(f"context: mode={mode}")
    return 0


def cmd_apply_proposal() -> int:
    """Apply the propose agent's structured `edit` (if any) to the scratch YAML."""
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)
    scratch_path = Path(session["scratch_path"])

    edit_raw = inputs.get("edit", "")
    if edit_raw:
        import yaml

        edit = json.loads(edit_raw)
        doc = yaml.safe_load(scratch_path.read_text(encoding="utf-8"))
        if "offload" in edit:
            try:
                offload_mod.apply_offload_edit(doc, edit["offload"], scratch_path.parent)
            except ValueError as error:
                raise DriverError(f"proposed offload edit is invalid: {error}") from error
        else:
            node = doc.get("pipeline", {}).get("nodes", {}).get(edit["node"])
            if node is None:
                raise DriverError(f"proposed edit names an unknown node: {edit['node']!r}")
            if edit["field"] == "tools" and not (
                isinstance(edit["value"], list) and all(isinstance(item, str) for item in edit["value"])
            ):
                raise DriverError(f"proposed tools edit must be a list of strings: {edit['value']!r}")
            node[edit["field"]] = edit["value"]
        scratch_path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")

    # Fixed, path-independent labels -- this diff_text is hashed into the
    # hypothesis signature (bug-001); the real target/scratch paths embed a
    # per-session run id that differs every session even for an identical
    # change, which broke cross-session matching of reverted hypotheses.
    diff_text = decide_mod.unified_diff_text(
        session["target_path"], scratch_path, fromfile="target", tofile="proposed"
    )

    # The `propose` agent's own token usage is real spend against the
    # session's token budget too, not just hypothesis remeasurement runs
    # (bug-012) -- read straight off this run's own state DB rather than
    # trusting any input the agent node itself could report.
    db_path = os.environ.get("ARTALIZED_DB_PATH")
    run_id = os.environ.get("ARTALIZED_RUN_ID")
    if db_path and run_id:
        # Charge only attempts not already charged in an earlier iteration
        # of this same session (bug-015) -- `propose_charged_attempt` is the
        # highest `propose` attempt whose usage has already been added to
        # `spent`.
        new_tokens, max_attempt = _node_usage_tokens(
            Path(db_path), run_id, "propose", session.get("propose_charged_attempt", 0)
        )
        session["loop_state"]["spent"] = session["loop_state"].get("spent", 0.0) + new_tokens
        if new_tokens:
            session.setdefault("attempt_ledger", []).append(
                {
                    "kind": "propose", "iteration": session["loop_state"].get("iteration", 0) + 1,
                    "run_id": run_id, "status": None, "passed": None, "tokens": new_tokens,
                    "cost": None, "wall_clock_seconds": None, "verdict": None,
                }
            )
        session["propose_charged_attempt"] = max_attempt
        _save_session(session_dir, session)
    else:
        _record_uncharged(session, "propose")
        _save_session(session_dir, session)

    diff_path = session_dir / _PROPOSAL_DIFF_NAME
    diff_path.write_text(diff_text, encoding="utf-8")
    _write_outputs(
        {
            "diff_path": str(diff_path),
            "category": inputs.get("category", ""),
            "change_summary": inputs.get("change_summary", ""),
            "target_nodes": inputs.get("target_nodes", "[]"),
        }
    )
    print("proposal applied to scratch pipeline")
    return 0


def _apply_route_text(session: dict[str, Any], findings_path: Path) -> str:
    """Say how approval of a pack target will be applied; empty for a bare target."""
    if not session.get("target_pack"):
        return ""
    provenance = backport_mod.read_provenance(Path(session["scratch_path"]).read_text(encoding="utf-8"))
    if provenance is not None:
        return (
            f"Approval is routed to backport handler {provenance.get('backport_handler')}; "
            f"the installed pack copy is never written. Findings file: {findings_path}"
        )
    return (
        "not applied: no generator or backport route; the diff is recorded in the findings file "
        f"{findings_path}. The installed pack copy is never written."
    )


def _report_within_ceiling(report_text: str, session_dir: Path) -> str:
    """Move the report's target-sized sections to a session file when the report is too large for `apply`.

    The report is the gate's output and `apply` receives it as a script-node input, which the engine
    leaves out of the environment above 16,384 bytes. A target with many nodes makes the per-node context section alone larger
    than that, so each such section is replaced by one line naming the file that holds it, until the
    report fits. Nothing is dropped: the moved text is appended to `report-detail.md` unchanged.
    """
    moved: list[str] = []
    for heading in _REPORT_MOVABLE_SECTIONS:
        if len(report_text.encode("utf-8")) <= _REPORT_MAX_BYTES:
            break
        start = report_text.find(f"\n{heading}\n")
        if start < 0:
            continue
        end = report_text.find("\n## ", start + 1 + len(heading))
        end = len(report_text) if end < 0 else end
        moved.append(report_text[start:end].strip("\n"))
        detail_path = session_dir / _REPORT_DETAIL_NAME
        pointer = f"{heading} -- moved to {detail_path} to keep the report within the engine's script-input ceiling"
        report_text = report_text[:start] + "\n" + pointer + "\n" + report_text[end:]
    if moved:
        (session_dir / _REPORT_DETAIL_NAME).write_text("\n\n".join(moved) + "\n", encoding="utf-8")
    return report_text


def cmd_report() -> int:
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)

    additional_context = os.environ.get(_ADDITIONAL_CONTEXT_ENV, "")
    if additional_context:
        # This is a review-rejection re-run: the target is unchanged from
        # the reviewer's point of view, close the session on the next
        # approval without applying anything.
        session["review"] = "rejected"
        _save_session(session_dir, session)
        findings_path = _findings_path(session)
        findings_doc = findings_mod.load(findings_path)
        findings_mod.record_session(
            findings_doc, session["target_hash"], session=session["run_id"],
            stop_reason=session.get("stop_reason", "unknown"), review="rejected",
            skipped_exercises=session.get("skipped_exercises"),
        )
        findings_mod.save(findings_path, findings_doc)
        report_text = "Rejected: the target is unchanged. Approve to close the session."
        _write_outputs({"report": report_text})
        print(report_text.splitlines()[0])
        return 0

    findings_path = _findings_path(session)
    findings_doc = findings_mod.load(findings_path)
    findings_mod.record_session(
        findings_doc, session["target_hash"], session=session["run_id"],
        stop_reason=session.get("stop_reason", "unknown"), review="pending",
        attempt_ledger=session.get("attempt_ledger", []),
        total_spend=decide_mod.session_spend(session.get("attempt_ledger", []))["tokens"],
        skipped_exercises=session.get("skipped_exercises"),
        exercises_hash=session.get("exercises_hash"),
        runs_per_variant=session.get("runs_per_variant"),
        binding_profile=_target_binding_profile(session),
        budget={
            "token_budget": session.get("token_budget"),
            "source": session.get("budget_source"),
            "derivation": session.get("budget_derivation"),
        },
        unbounded_steps=session.get("unbounded_steps", []),
        budget_refusal=session.get("budget_refusal"),
        target_not_measured=session.get("target_not_measured", ""),
    )
    findings_mod.save(findings_path, findings_doc)

    diff_text = decide_mod.semantic_diff_text(session["target_path"], session["scratch_path"])
    report_session = {**session, "apply_route": _apply_route_text(session, findings_path)}
    report_text = decide_mod.render_report(
        findings_doc, session["target_hash"], report_session, session.get("stop_reason", "unknown"), diff_text,
    )
    report_text = f"{summary_mod.render_summary(session)}\n{report_text}"
    report_text = _report_within_ceiling(report_text, session_dir)
    _write_outputs({"report": report_text})
    print(report_text.splitlines()[0])
    return 0


def cmd_apply() -> int:
    inputs = _read_inputs()
    session_dir = Path(inputs["session_dir"])
    session = _load_session(session_dir)
    workspace = _workspace_root(session)

    if session.get("review") == "rejected":
        # Only "applied" is a declared output on the `apply` node -- an
        # extra key here fails the engine's output-schema validation.
        _write_outputs({"applied": "false"})
        print("rejected -- target left unchanged")
        return 0

    if session.get("target_pack"):
        return _apply_pack_target(session_dir, session, workspace)

    target_path = Path(session["target_path"])
    scratch_path = Path(session["scratch_path"])
    before_text = target_path.read_text(encoding="utf-8")
    target_path.write_bytes(scratch_path.read_bytes())

    revalidated, review_report = edit_common_mod.revalidate_pipeline(target_path, workspace)
    if not revalidated:
        raise DriverError(f"applied target failed post-apply engine validation:\n{review_report}")

    session["review"] = "approved"
    _save_session(session_dir, session)

    findings_path = _findings_path(session)
    findings_doc = findings_mod.load(findings_path)
    findings_mod.record_session(
        findings_doc, session["target_hash"], session=session["run_id"],
        stop_reason=session.get("stop_reason", "unknown"), review="approved",
        skipped_exercises=session.get("skipped_exercises"),
    )

    # A target declaring provenance is regenerated from its
    # sources, so the approved change is routed to the declared backport
    # handler. The improved pipeline stays written either way; a failed
    # backport is recorded so the loss on next regeneration is visible.
    provenance = backport_mod.read_provenance(scratch_path.read_text(encoding="utf-8"))
    if provenance is not None:
        _backport_and_record(
            workspace, session, findings_doc, provenance,
            before_text=before_text, improved_text=target_path.read_text(encoding="utf-8"),
            label=target_path.name,
        )
    findings_mod.save(findings_path, findings_doc)

    _write_outputs({"applied": "true"})
    print(f"applied changes to {target_path}")
    return 0


def _backport_and_record(
    workspace: Path,
    session: dict[str, Any],
    findings_doc: dict[str, Any],
    provenance: dict[str, Any],
    *,
    before_text: str,
    improved_text: str,
    label: str,
) -> dict[str, Any]:
    """Route one approved change to the declared backport handler and record the outcome."""
    backport_record = backport_mod.backport(
        workspace, provenance,
        before_text=before_text,
        improved_text=improved_text,
        label=label,
        findings_entry={
            "pipeline_id": findings_doc.get("pipeline_id"),
            "provenance": provenance,
            **findings_doc.get("targets", {}).get(session["target_hash"], {}),
            # Hypothesis ids restart in every session, so the handler scopes the reason it writes for a tier to
            # the session being backported.
            "session": session["run_id"],
        },
    )
    findings_mod.record_backport(
        findings_doc, session["target_hash"], session=session["run_id"], backport=backport_record,
    )
    print(f"backport {backport_record['status']} (regeneration {backport_record['regeneration']})")
    return backport_record


def _apply_pack_target(session_dir: Path, session: dict[str, Any], workspace: Path) -> int:
    """Apply an approved change to a pack target without writing the installed pack copy.

    The installed copy is generated or vendored content, so the only safe route
    is the declared provenance backport handler. A target without provenance has
    no route: the approved diff is recorded in the findings file and nothing is
    written. Only ``applied`` is a declared output on the ``apply`` node.
    """
    target_path = Path(session["target_path"])
    scratch_path = Path(session["scratch_path"])
    before_text = target_path.read_text(encoding="utf-8")
    improved_text = scratch_path.read_text(encoding="utf-8")

    session["review"] = "approved"
    _save_session(session_dir, session)

    findings_path = _findings_path(session)
    findings_doc = findings_mod.load(findings_path)
    findings_mod.record_session(
        findings_doc, session["target_hash"], session=session["run_id"],
        stop_reason=session.get("stop_reason", "unknown"), review="approved",
        skipped_exercises=session.get("skipped_exercises"),
    )

    provenance = backport_mod.read_provenance(improved_text)
    applied = False
    if improved_text == before_text:
        # A session that kept no change has nothing to route; a backport attempt on an empty
        # diff would record a failure that reads as a lost change.
        print("no kept change: nothing to backport or record as not applied")
    elif provenance is not None:
        backport_record = _backport_and_record(
            workspace, session, findings_doc, provenance,
            before_text=before_text, improved_text=improved_text, label=target_path.name,
        )
        applied = backport_record["status"] in _CARRIED_BACKPORT_STATUSES
        print(f"routed to backport handler {provenance.get('backport_handler')}; installed pack copy unchanged")
    else:
        diff_text = decide_mod.semantic_diff_text(target_path, scratch_path)
        findings_mod.record_not_applied(
            findings_doc, session["target_hash"], session=session["run_id"],
            diff_text=diff_text, reason=_NO_ROUTE_REASON,
        )
        print(f"not applied: {_NO_ROUTE_REASON}; the diff is recorded in {findings_path}")
        print(diff_text)
    findings_mod.save(findings_path, findings_doc)

    _write_outputs({"applied": "true" if applied else "false"})
    return 0


_COMMANDS = {
    "validate": cmd_validate,
    "baseline": cmd_baseline,
    "context": cmd_context,
    "apply_proposal": cmd_apply_proposal,
    "measure": cmd_measure,
    "evaluate_prepare": cmd_evaluate_prepare,
    "decide": cmd_decide,
    "report": cmd_report,
    "apply": cmd_apply,
}


def main(argv: list[str] | None = None) -> int:
    """Dispatch to a subcommand.

    A pipeline `script:` node's file-reference address cannot carry trailing
    CLI arguments (`pack_resolution.resolve_pack_address` only matches a bare
    `<pack>:<relative>` address), so every node using this driver names its
    step through the ``step`` input key instead -- read here as the
    ``ARTALIZED_INPUT_step`` environment variable the engine sets for a
    resolved ``input:`` entry of that name. ``argv`` is kept for direct/test
    invocation (``python improver_pipeline.py validate``), which takes
    priority when given.
    """
    argv = argv if argv is not None else sys.argv[1:]
    command = argv[0] if argv else os.environ.get("ARTALIZED_INPUT_step", "")
    if command not in _COMMANDS:
        print(f"improver_pipeline: unknown command {command!r}", file=sys.stderr)
        return 1
    try:
        return _COMMANDS[command]()
    except (DriverError, inputs_mod.InputError) as exc:
        print(f"improver_pipeline {command}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
