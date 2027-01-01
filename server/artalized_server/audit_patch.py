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

"""Audit patches: the model-free plan and the proof decision (REQ-PIPELINE-109).

A deep audit's findings can be turned into patched copies of the judged nodes. `AuditPatchPlanner`
decides, without a model call, which of the selected findings can be patched and what that is
estimated to cost: authoring the patch, replaying the finding's executions on both sides and
judging the samples. It also runs the replay preflight per execution, so a person sees a finding
that can only end `unproven` before anything is spent. The plan is stored as `proposed`; nothing is
spent until it is approved.

`decide_patch` is the other end: a pure function that takes the finished replay comparisons, the
regression-test result and the auditor's verdicts on the samples, and says whether they prove the
patch better by the criterion of the finding's scope.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, replace
from pathlib import Path

from artalized_pipeline.history_config import load_history_settings_or_defaults
from artalized_pipeline.models import SideEffects
from artalized_pipeline.replay_executor import SIDE_A, SIDE_B
from artalized_pipeline.replay_fidelity import PART_EXTERNAL_RESPONSES, ROUTE_MOCK, SUBSTITUTED
from artalized_pipeline.sample_statistics import spread_block

from .audit_patch_nodes import (
    BRIEF_KIND,
    CONTRACT_KIND,
    InstalledNode,
    InstalledNodeError,
    InstalledNodeLocator,
    PatchableFile,
    resolve_installed_node,
)
from .audit_verdicts import list_deep_verdicts_for_deep_audit, standing_deep_verdict_ids
from .deep_audit import (
    EFFICIENCY_SCOPE,
    ESTIMATE_BASIS_EVIDENCE_SIZE,
    EXECUTED_STATUSES,
    OUTPUT_ALLOWANCE_TOKENS,
    DeepAuditPlanner,
    average_measured_tokens,
    scope_versions,
    tokens_for_characters,
)
from .deep_audit_evidence import DeepAuditEvidence
from .node_history import REPLAY_EXCLUSION_SQL
from .replay import ReplayLaunchError
from .run_audit import load_scope_catalog
from .run_monitor import NewAuditPatch, RunMonitorStore

FIT_SCOPE = "fit"
ROBUSTNESS_SCOPE = "robustness"
SIDES_PER_REPLAY = 2
ESTIMATE_BASIS_MEASURED = "definition_mean"
ESTIMATE_BASIS_NO_MODEL = "no_model"

# What the replay preflight of one execution found; only `ready` can prove a patch.
PREFLIGHT_READY = "ready"
PREFLIGHT_REFUSED = "refused"
PREFLIGHT_MOCK_SUBSTITUTE = "mock_substitute"
PREFLIGHT_DEFINITION_DIFFERS = "definition_differs"

PATCH_PROVEN = "proven"
PATCH_UNPROVEN = "unproven"
COMPARISON_COMPLETED = "completed"
SAMPLE_COMPLETED = "completed"
_VERDICT_PASS = "pass"
_VERDICT_FINDING = "finding"

# The two sides of a replay as the decision figures name them, with their stored side letter.
_ORIGINAL = "original"
_PATCHED = "patched"
SIDES = {_ORIGINAL: SIDE_A, _PATCHED: SIDE_B}


REASON_DEFINITION_CHANGED = (
    "the node's definition changed since it was judged; run a new deep audit"
)


class AuditPatchPlanError(ValueError):
    """A plan request was refused; `field` names the argument at fault."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


@dataclass(frozen=True)
class BuiltAuditPatchPlan:
    """A plan that has been built and not yet stored, with the node of each planned verdict."""

    plan: dict
    cap_tokens: int
    installed: dict[str, InstalledNode]


class AuditPatchPlanner:
    """Builds and stores the proposed patch plan of a deep audit's findings; calls no model."""

    def __init__(self, store: RunMonitorStore, db_path: Path) -> None:
        self._store = store
        self._evidence = DeepAuditEvidence(store, db_path)
        self._nodes = InstalledNodeLocator(store)

    def plan(self, project_id: str, deep_audit_id: str, verdict_ids: list[str]) -> dict:
        """Build the plan for the selected verdicts, store it and return the stored record.

        A finding that cannot be patched gets its `not_patched` row now; one that can gets a row
        only when the plan is approved.

        Raises:
            AuditPatchPlanError: see `build`.
        """
        built = self.build(project_id, deep_audit_id, verdict_ids)
        record = self._store.create_audit_patch_plan(
            project_id, deep_audit_id, built.plan, built.cap_tokens
        )
        self._store.create_audit_patches(
            record["id"],
            [
                NewAuditPatch(
                    entry["verdict_id"],
                    entry["node_identity"],
                    entry["scope"],
                    entry["judged_definition_hash"],
                    status="not_patched",
                    reason=entry["reason"],
                )
                for entry in built.plan["not_patched"]
            ],
        )
        return record

    def build(
        self, project_id: str, deep_audit_id: str, verdict_ids: list[str]
    ) -> BuiltAuditPatchPlan:
        """Build a plan without storing it.

        Raises:
            AuditPatchPlanError: the deep audit is not one of the project, `verdict_ids` is no
                list of its verdicts, or a verdict already has a patch that is proven or in
                progress.
        """
        if not _is_identifier_list(verdict_ids):
            raise AuditPatchPlanError(
                "verdict_ids", "name the verdicts to patch as a list of verdict ids"
            )
        audit = self._store.get_deep_audit_plan(deep_audit_id)
        if audit is None or audit["project_id"] != project_id:
            raise AuditPatchPlanError("deep_audit_id", f"unknown deep audit {deep_audit_id}")
        selected = list(dict.fromkeys(verdict_ids))
        planned: list[dict] = []
        not_patched: list[dict] = []
        installed_nodes: dict[str, InstalledNode] = {}
        with self._store.open_read_connection() as conn:
            verdicts = {
                verdict["verdict_id"]: verdict
                for verdict in list_deep_verdicts_for_deep_audit(conn, deep_audit_id)
            }
            self._refuse_unusable(selected, verdicts, deep_audit_id)
            try:
                workspace_root, pipeline_path = self._nodes.audited_pipeline(deep_audit_id)
            except InstalledNodeError as error:
                raise AuditPatchPlanError("deep_audit_id", str(error)) from error
            versions = scope_versions(load_scope_catalog(workspace_root))
            resolve = _installed_node_resolver(workspace_root, pipeline_path)
            for verdict_id in selected:
                verdict = verdicts[verdict_id]
                executions = _executions(conn, verdict)
                judged_hash = executions[0]["definition_hash"]
                reason = _unpatchable_verdict_reason(conn, verdict, judged_hash, versions)
                installed = None
                if reason is None:
                    installed, reason = _patchable_node(resolve, executions[0])
                if installed is None:
                    not_patched.append(
                        {**_finding_identity(verdict, executions[0]), "reason": reason}
                    )
                else:
                    installed_nodes[verdict_id] = installed
                    planned.append(
                        self._plan_finding(conn, project_id, verdict, executions, installed)
                    )
        cap_tokens = sum(entry["estimate_tokens"] for entry in planned)
        plan = {
            "findings": planned,
            "not_patched": not_patched,
            "cap_tokens": cap_tokens,
            "request": {"verdict_ids": selected},
        }
        return BuiltAuditPatchPlan(plan, cap_tokens, installed_nodes)

    def _refuse_unusable(
        self, selected: list[str], verdicts: dict[str, dict], deep_audit_id: str
    ) -> None:
        """Refuse a verdict of another audit, and one that a patch already covers."""
        for verdict_id in selected:
            if verdict_id not in verdicts:
                raise AuditPatchPlanError(
                    "verdict_ids", f"deep audit {deep_audit_id} has no verdict {verdict_id}"
                )
            blocking = self._store.get_blocking_audit_patch(verdict_id)
            if blocking is not None:
                raise AuditPatchPlanError(
                    "verdict_ids",
                    f"verdict {verdict_id} already has patch {blocking['id']}, "
                    f"which is {blocking['status']}",
                )

    def _plan_finding(
        self,
        conn: sqlite3.Connection,
        project_id: str,
        verdict: dict,
        executions: list[sqlite3.Row],
        installed: InstalledNode,
    ) -> dict:
        """The plan entry of one finding: its files, its executions and the estimate per step."""
        files = installed.patchable_files()
        file_characters = sum(file.path.stat().st_size for file in files.values())
        evidence_characters = {
            row["id"]: self._evidence.of_execution(conn, row["id"]).sizes()["evidence_size"]
            for row in executions
        }
        invokes_model = installed.invokes_model()
        samples = load_history_settings_or_defaults().replay_default_samples if invokes_model else 1
        mean_tokens = _mean_execution_tokens(conn, installed.definition_hash)
        execution_entries = []
        for row in executions:
            sample_tokens = 0
            if invokes_model:
                sample_tokens = mean_tokens or (
                    tokens_for_characters(evidence_characters[row["id"]]) + OUTPUT_ALLOWANCE_TOKENS
                )
            execution_entries.append(
                {
                    "node_run_id": row["id"],
                    "run_id": row["run_id"],
                    "status": row["status"],
                    "replay_estimate_tokens": samples * SIDES_PER_REPLAY * sample_tokens,
                    "preflight": self._preflight(project_id, row),
                }
            )
        sessions_per_execution = len(
            sides_to_judge(
                verdict["scope"],
                deterministic=not invokes_model,
                tested=_is_always_tested(installed, files),
            )
        )
        judging = [
            DeepAuditPlanner.estimate_session(conn, 1, characters + file_characters)
            for characters in evidence_characters.values()
        ]
        # The author reads all the evidence and the files, and returns whole replacement files.
        estimate = {
            "authoring_tokens": tokens_for_characters(
                sum(evidence_characters.values()) + file_characters
            )
            + tokens_for_characters(file_characters)
            + OUTPUT_ALLOWANCE_TOKENS,
            "authoring_basis": ESTIMATE_BASIS_EVIDENCE_SIZE,
            "replay_tokens": sum(entry["replay_estimate_tokens"] for entry in execution_entries),
            "replay_basis": _replay_basis(invokes_model, mean_tokens),
            "judging_tokens": sessions_per_execution * sum(entry.tokens for entry in judging),
            "judging_basis": judging[0].basis,
        }
        return {
            **_finding_identity(verdict, executions[0]),
            "node_type": executions[0]["node_type"],
            "severity": verdict["severity"],
            "finding": verdict["reason"],
            "proposal": verdict["proposal"],
            "patchable_files": list(files),
            "samples_per_side": samples,
            "judging_sessions": sessions_per_execution * len(executions),
            "executions": execution_entries,
            "can_be_proven": all(
                entry["preflight"]["outcome"] == PREFLIGHT_READY for entry in execution_entries
            ),
            "estimate": estimate,
            "estimate_tokens": estimate["authoring_tokens"]
            + estimate["replay_tokens"]
            + estimate["judging_tokens"],
        }

    def _preflight(self, project_id: str, execution: sqlite3.Row) -> dict:
        """What a replay of one execution would meet; information, never a reason to refuse.

        `definition_differs`: a replay runs the profile the pipeline declares, so side A of an
        execution that ran on another profile is not the judged definition.
        """
        outcome, code, message = PREFLIGHT_READY, None, None
        try:
            prepared = self._store.prepare_node_replay(project_id, execution["id"], None, None)
        except ReplayLaunchError as refusal:
            outcome, code, message = PREFLIGHT_REFUSED, refusal.code, refusal.message
        else:
            external = prepared.fidelity[PART_EXTERNAL_RESPONSES]
            if prepared.definition_hash_a != execution["definition_hash"]:
                outcome = PREFLIGHT_DEFINITION_DIFFERS
                message = (
                    "a replay runs the pipeline's declared binding profile, under which the "
                    "installed definition is not the judged one (the execution ran on profile "
                    f"'{execution['binding_profile']}')"
                )
            elif external["status"] == SUBSTITUTED and execution["binding_profile"] != ROUTE_MOCK:
                outcome, message = PREFLIGHT_MOCK_SUBSTITUTE, external["detail"]
        return {"outcome": outcome, "code": code, "message": message}


def _is_identifier_list(value: object) -> bool:
    return (
        isinstance(value, list)
        and bool(value)
        and all(isinstance(entry, str) and entry for entry in value)
    )


def _executions(conn: sqlite3.Connection, verdict: dict) -> list[sqlite3.Row]:
    """The node runs a verdict rests on, in the order it was given them."""
    return [
        conn.execute("SELECT * FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        for node_run_id in verdict["execution_node_run_ids"]
    ]


def _finding_identity(verdict: dict, execution: sqlite3.Row) -> dict:
    return {
        "verdict_id": verdict["verdict_id"],
        "node_identity": verdict["node_identity"] or execution["node_id"],
        "scope": verdict["scope"],
        "judged_definition_hash": execution["definition_hash"],
    }


def _unpatchable_verdict_reason(
    conn: sqlite3.Connection,
    verdict: dict,
    judged_hash: str | None,
    versions: dict[str, int] | None,
) -> str | None:
    """Why the verdict itself rules a patch out; None when it is a standing finding."""
    scope = verdict["scope"]
    standing = standing_deep_verdict_ids(conn, judged_hash or "", versions)
    reason = None
    if verdict["verdict"] != "finding":
        reason = f"the verdict is '{verdict['verdict']}', not a finding"
    elif scope == FIT_SCOPE:
        reason = (
            "a fit finding asks for another node type or topology, "
            "which a patched copy of the node cannot give"
        )
    elif standing.get(scope) != verdict["verdict_id"]:
        reason = "the finding no longer stands: a later verdict or scope version replaced it"
    return reason


_Resolver = Callable[[str, str | None], InstalledNode]


def _installed_node_resolver(workspace_root: Path, pipeline_path: Path) -> _Resolver:
    """`resolve_installed_node` for one pipeline, reading each node once per plan."""
    resolved: dict[tuple[str, str | None], InstalledNode] = {}

    def resolve(node_identity: str, binding_profile: str | None) -> InstalledNode:
        key = (node_identity, binding_profile)
        if key not in resolved:
            resolved[key] = resolve_installed_node(
                workspace_root, pipeline_path, node_identity, binding_profile
            )
        return resolved[key]

    return resolve


def _patchable_node(
    resolve: _Resolver, execution: sqlite3.Row
) -> tuple[InstalledNode | None, str | None]:
    """The installed node when it can be patched, else None and the reason."""
    installed: InstalledNode | None = None
    reason: str | None
    try:
        installed = resolve(execution["node_identity"] or "", execution["binding_profile"])
    except InstalledNodeError as error:
        reason = str(error)
    else:
        reason = _unpatchable_node_reason(installed, execution["definition_hash"])
    return (installed, None) if reason is None else (None, reason)


def _unpatchable_node_reason(installed: InstalledNode, judged_hash: str | None) -> str | None:
    node = installed.node
    reason = None
    if installed.definition_hash != judged_hash:
        reason = REASON_DEFINITION_CHANGED
    elif not installed.patchable_files():
        if node.prompt is not None:
            reason = "the node has an inline prompt, which lives in the pipeline file"
        elif node.script is not None:
            reason = "the node has an inline script, which lives in the pipeline file"
        else:
            reason = "the node has no installed file that a patch may replace"
    return reason


def _is_always_tested(installed: InstalledNode, files: dict[str, PatchableFile]) -> bool:
    """Whether every patch of the files gets a regression test.

    An external script is never run in one, a brief has none, and a contract has none when an
    execution recorded no output to check. Which files a patch changes is not known when it is
    estimated, so a file that allows a patch without a test counts as one.
    """
    kinds = {file.kind for file in files.values()}
    external = installed.node.side_effects == SideEffects.EXTERNAL
    return not external and not kinds & {BRIEF_KIND, CONTRACT_KIND}


def _mean_execution_tokens(conn: sqlite3.Connection, definition_hash: str) -> int:
    """The mean measured tokens of the definition's own executions, replays left out; 0 without one."""
    placeholders = ", ".join("?" for _ in EXECUTED_STATUSES)
    mean = average_measured_tokens(
        conn,
        "node_runs n JOIN runs r ON r.id = n.run_id",
        prefix="n.usage_",
        where=f"n.definition_hash = ? AND n.status IN ({placeholders}) AND {REPLAY_EXCLUSION_SQL}",
        parameters=(definition_hash, *EXECUTED_STATUSES),
    )
    return round(mean or 0)


def _replay_basis(invokes_model: bool, mean_tokens: int) -> str:
    if not invokes_model:
        basis = ESTIMATE_BASIS_NO_MODEL
    elif mean_tokens:
        basis = ESTIMATE_BASIS_MEASURED
    else:
        basis = ESTIMATE_BASIS_EVIDENCE_SIZE
    return basis


@dataclass(frozen=True)
class ReplayedExecution:
    """One execution of the finding with what its replay and the judging of its samples gave.

    `comparison` has the shape `replay_store.get_comparison` returns. A verdict is the auditor's
    answer on one side's samples, `{verdict, severity}`, for the scope the criterion reads:
    `intent` for an efficiency finding, else the finding's own scope.
    """

    node_run_id: str
    binding_profile: str | None
    comparison: dict | None
    original_verdict: dict | None = None
    patched_verdict: dict | None = None


@dataclass(frozen=True)
class RegressionTestResult:
    """Whether the rendered regression test passed on the installed and on the patched files."""

    passed_on_installed: bool
    passed_on_patched: bool


@dataclass(frozen=True)
class PatchDecision:
    """`proven` or `unproven`, the failed condition when unproven, and the compared figures."""

    status: str
    reason: str | None
    figures: dict


def decide_patch(
    scope: str,
    judged_definition_hash: str,
    executions: Sequence[ReplayedExecution],
    *,
    deterministic: bool,
    regression_test: RegressionTestResult | None = None,
) -> PatchDecision:
    """Decide whether the replays prove the patch by the criterion of the finding's scope.

    `deterministic` says that the node invokes no model. With a rendered test, that test then
    decides an intent or correctness finding and the auditor can only reject the patched output.
    Every execution counts on its own: figures of executions with different inputs are never
    pooled, except the failed samples of a robustness finding.
    """
    compared = [_execution_figures(execution) for execution in executions]
    failed_samples = {side: sum(entry[side]["failed"] for entry in compared) for side in SIDES}
    figures = {
        "scope": scope,
        "comparison_ids": [
            entry["comparison_id"] for entry in compared if entry["comparison_id"] is not None
        ],
        "executions": compared,
        "failed_samples": failed_samples,
        "regression_test": asdict(regression_test) if regression_test is not None else None,
    }
    reason = None if compared else "the finding names no execution to replay"
    for execution, entry in zip(executions, compared, strict=True):
        reason = reason or _unusable_replay_reason(execution, entry, judged_definition_hash)
    reason = reason or regression_test_reason(
        scope, deterministic=deterministic, regression_test=regression_test
    )
    if reason is None:
        if scope == EFFICIENCY_SCOPE:
            reason = _efficiency_reason(compared)
        elif scope == ROBUSTNESS_SCOPE:
            reason = _robustness_reason(failed_samples)
        elif deterministic and regression_test is not None:
            reason = _rejected_patched_output_reason(compared)
        else:
            reason = _judged_reason(compared)
    return PatchDecision(PATCH_PROVEN if reason is None else PATCH_UNPROVEN, reason, figures)


def regression_test_reason(
    scope: str, *, deterministic: bool, regression_test: RegressionTestResult | None
) -> str | None:
    """Why the rendered test alone rules a proof out; None when it does not or there is none."""
    decides = deterministic and scope not in (EFFICIENCY_SCOPE, ROBUSTNESS_SCOPE)
    reason = None
    if regression_test is not None:
        if not regression_test.passed_on_patched:
            reason = "the regression test fails on the patched file"
        elif decides and regression_test.passed_on_installed:
            reason = (
                "the regression test passes on the installed file, so it does not show the finding"
            )
    return reason


def unusable_replay_reason(execution: ReplayedExecution, judged_definition_hash: str) -> str | None:
    """Why the replay of one execution proves nothing for any scope; None when it can."""
    return _unusable_replay_reason(execution, _execution_figures(execution), judged_definition_hash)


def sides_to_judge(scope: str, *, deterministic: bool, tested: bool) -> tuple[str, ...]:
    """The stored letters of the sides whose samples the criterion needs a verdict on."""
    if scope == ROBUSTNESS_SCOPE:
        sides: tuple[str, ...] = ()
    elif scope != EFFICIENCY_SCOPE and deterministic and tested:
        sides = (SIDES[_PATCHED],)
    else:
        sides = tuple(SIDES.values())
    return sides


def reason_without_verdicts(
    scope: str,
    judged_definition_hash: str,
    executions: Sequence[ReplayedExecution],
    *,
    deterministic: bool,
    regression_test: RegressionTestResult | None,
) -> str | None:
    """Why no verdict could prove the patch any more; None when judging the samples can.

    It decides with the verdicts that favour the patch most, so the samples of a patch that is
    already ruled out are never judged at a cost.
    """
    passes = {"verdict": _VERDICT_PASS}
    original = passes if scope == EFFICIENCY_SCOPE else {"verdict": _VERDICT_FINDING}
    return decide_patch(
        scope,
        judged_definition_hash,
        [
            replace(execution, original_verdict=original, patched_verdict=passes)
            for execution in executions
        ],
        deterministic=deterministic,
        regression_test=regression_test,
    ).reason


def _execution_figures(execution: ReplayedExecution) -> dict:
    """The compared figures of one execution, also shown as before/after metrics."""
    comparison = execution.comparison
    samples = comparison["samples"] if comparison is not None else []
    verdicts = {_ORIGINAL: execution.original_verdict, _PATCHED: execution.patched_verdict}
    return {
        "node_run_id": execution.node_run_id,
        "comparison_id": comparison["id"] if comparison is not None else None,
        **{
            name: _side_figures(
                [entry for entry in samples if entry["side"] == side], verdicts[name]
            )
            for name, side in SIDES.items()
        },
    }


def _side_figures(samples: list[dict], verdict: dict | None) -> dict:
    """One side's figures; a sample that did not complete failed, whatever its outcome is called.

    The median is None when any sample reported no tokens, so a partly measured side never
    counts as measured.
    """
    tokens = [sample["total_tokens"] for sample in samples]
    completed = sum(sample["outcome"] == SAMPLE_COMPLETED for sample in samples)
    return {
        "samples": len(samples),
        "completed": completed,
        "failed": len(samples) - completed,
        "median_tokens": None if None in tokens else spread_block(tokens)["median"],
        "verdict": verdict,
    }


def _unusable_replay_reason(
    execution: ReplayedExecution, figures: dict, judged_definition_hash: str
) -> str | None:
    """Why the replay of one execution proves nothing for any scope; None when it can."""
    comparison = execution.comparison
    name = f"execution {execution.node_run_id}"
    if comparison is None:
        return f"{name} has no replay comparison"
    if comparison["status"] != COMPARISON_COMPLETED:
        detail = f": {comparison['refusal_reason']}" if comparison["refusal_reason"] else ""
        return f"the replay of {name} is {comparison['status']}{detail}"

    original, patched = figures[_ORIGINAL], figures[_PATCHED]
    external = (comparison["fidelity"] or {}).get(PART_EXTERNAL_RESPONSES, {})
    reason = None
    if comparison["definition_hash_a"] != judged_definition_hash:
        reason = f"the replay of {name} ran an original definition that is not the judged one"
    elif external.get("status") == SUBSTITUTED and execution.binding_profile != ROUTE_MOCK:
        reason = f"the replay of {name} ran on a mock substitute for the live recording"
    elif not original["samples"] or not patched["samples"]:
        reason = f"the replay of {name} has no samples on one side"
    elif patched["completed"] * original["samples"] < original["completed"] * patched["samples"]:
        reason = (
            f"on {name} the patched side completes less often: {patched['completed']} of "
            f"{patched['samples']} samples, the original {original['completed']} of "
            f"{original['samples']}"
        )
    return reason


def _efficiency_reason(compared: list[dict]) -> str | None:
    reason = None
    lower_on_one = False
    for entry in compared:
        name = f"execution {entry['node_run_id']}"
        before, after = (entry[side]["median_tokens"] for side in SIDES)
        if before is None or after is None:
            reason = reason or f"the tokens of {name} were not measured on every sample"
        elif after > before:
            reason = reason or f"on {name} the median tokens rose from {before} to {after}"
        else:
            lower_on_one = lower_on_one or after < before
        reason = reason or _missing_verdict_reason(entry, SIDES)
        if reason is None and not _equivalent(
            entry[_ORIGINAL]["verdict"], entry[_PATCHED]["verdict"]
        ):
            reason = (
                f"on {name} the patched side's intent verdict is not equivalent to the original's"
            )
    if reason is None and not lower_on_one:
        reason = "the median tokens are lower on no execution"
    return reason


def _robustness_reason(failed: dict[str, int]) -> str | None:
    reason = None
    if not failed[_ORIGINAL]:
        reason = "the replay shows no failure on the original side"
    elif failed[_PATCHED] >= failed[_ORIGINAL]:
        reason = (
            f"the patched side has {failed[_PATCHED]} failed samples, "
            f"the original {failed[_ORIGINAL]}"
        )
    return reason


def _judged_reason(compared: list[dict]) -> str | None:
    reason = next(
        filter(None, (_missing_verdict_reason(entry, (_ORIGINAL,)) for entry in compared)), None
    )
    if reason is None and not any(
        entry[_ORIGINAL]["verdict"]["verdict"] == _VERDICT_FINDING for entry in compared
    ):
        reason = "the original side does not reproduce the finding on any execution"
    return reason or _rejected_patched_output_reason(compared)


def _rejected_patched_output_reason(compared: list[dict]) -> str | None:
    """Why the auditor does not accept the patched output on every execution."""
    reason = None
    for entry in compared:
        reason = reason or _missing_verdict_reason(entry, (_PATCHED,))
        if reason is None and entry[_PATCHED]["verdict"]["verdict"] != _VERDICT_PASS:
            reason = (
                f"the auditor does not pass the patched output of execution {entry['node_run_id']}"
            )
    return reason


def _missing_verdict_reason(entry: dict, sides: Iterable[str]) -> str | None:
    missing = next((side for side in sides if entry[side]["verdict"] is None), None)
    reason = None
    if missing is not None:
        reason = f"execution {entry['node_run_id']} has no verdict on the {missing} side"
    return reason


def _equivalent(original: dict, patched: dict) -> bool:
    """Same verdict, and for a finding the same severity."""
    return all(original.get(field) == patched.get(field) for field in ("verdict", "severity"))
