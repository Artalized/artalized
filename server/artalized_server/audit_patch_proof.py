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

"""Proving ingested audit patches: replay, judging and the decision (REQ-PIPELINE-109).

`AuditPatchProver` takes each ingested patch of a plan in turn. It replays the finding's executions
one at a time, original against patched, has the auditor judge the samples where the criterion
needs a verdict, and stores the decision with the figures it compared. Every replay and every
judging run is a paid step: its start is recorded first, and none starts once the plan's measured
spend plus its estimate exceeds the approved cap. A step that is already recorded was started by an
earlier server lifetime: its stored result is used, and it is never started again. While the server
is being upgraded no run may start, so a step waits for the end of the upgrade.

The verdicts on samples stay on the patch. Stored as audit verdicts they would count as standing
for the node's definition.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path

from artalized_pipeline.audit_model import SPEND_ESTIMATE_KEY
from artalized_pipeline.replay_executor import SIDE_A, SIDE_B

from .audit_patch import (
    EFFICIENCY_SCOPE,
    PATCH_UNPROVEN,
    REASON_DEFINITION_CHANGED,
    SIDES,
    PatchDecision,
    RegressionTestResult,
    ReplayedExecution,
    decide_patch,
    reason_without_verdicts,
    regression_test_reason,
    sides_to_judge,
    unusable_replay_reason,
)
from .audit_patch_ledger import (
    JUDGE_STEP,
    REPLAY_STEP,
    AuditPatchLedger,
    PlannedStep,
    SpendCapReachedError,
    interrupted_reason,
    recorded_steps,
)
from .audit_patch_nodes import InstalledNode, InstalledNodeLocator, newest_binding_profile
from .capped_pack_run import CappedPackRuns, work_list_file
from .deep_audit import DeepAuditPlanner
from .deep_audit_evidence import DeepAuditEvidence, NodeSource, node_sources
from .deep_audit_service import AUDITOR
from .replay import PreparedReplay, ReplayLaunchError
from .run_audit import (
    AUDIT_ITEM_SHORT_ID,
    InvalidVerdictError,
    ScopeSpec,
    extract_verdict_object,
    load_scope_catalog,
    validate_item_response,
)
from .run_monitor import RunMonitorStore, known_record
from .run_start_gate import RunStartGate, UpgradeInProgressError

_logger = logging.getLogger(__name__)

WORK_LIST_DIRECTORY = "audit-patch"
INTENT_SCOPE = "intent"
_SIDE_NAMES = {letter: name for name, letter in SIDES.items()}
_UNDECIDED_STATUSES = ("replaying", "judging")
_ENDED_COMPARISON_STATUSES = ("completed", "refused", "failed")

# Called with the patch, the work list (one item per judged side of an execution), the cap left in
# tokens and the binding profile of the audited executions; returns the auditor run's id.
JudgeLauncher = Callable[[dict, list[dict], int, str | None], Awaitable[str]]


class _UndecidableError(Exception):
    """The patch stays unproven for a reason no comparison shows; the message is the reason."""


@dataclass
class _Proof:
    """One patch on its way to a decision."""

    plan: dict
    patch: dict
    finding: dict
    installed: InstalledNode
    deterministic: bool
    regression_test: RegressionTestResult | None
    executions: list[ReplayedExecution] = field(default_factory=list)
    # Why an answer of the auditor is no verdict, one text per session at fault.
    judging_problems: list[str] = field(default_factory=list)

    @property
    def judged_hash(self) -> str:
        return self.patch["judged_definition_hash"]

    @property
    def criterion_scope(self) -> str:
        """The scope the auditor judges the samples for."""
        scope = self.patch["scope"]
        return INTENT_SCOPE if scope == EFFICIENCY_SCOPE else scope

    def decide(self) -> PatchDecision:
        return decide_patch(
            self.patch["scope"],
            self.judged_hash,
            self.executions,
            deterministic=self.deterministic,
            regression_test=self.regression_test,
        )

    def unproven(self, reason: str) -> PatchDecision:
        """An unproven decision with the figures of the comparisons made so far."""
        return replace(self.decide(), status=PATCH_UNPROVEN, reason=reason)


class AuditPatchProver:
    """Replays, judges and decides the ingested patches of a plan under its approved cap."""

    def __init__(
        self,
        run_monitor: RunMonitorStore,
        nodes: InstalledNodeLocator,
        evidence: DeepAuditEvidence,
        ledger: AuditPatchLedger,
        runs: CappedPackRuns,
        runner,
        *,
        start_gate: RunStartGate,
        judge_launcher: JudgeLauncher | None,
        poll_seconds: float,
    ) -> None:
        self._store = run_monitor
        self._nodes = nodes
        self._evidence = evidence
        self._ledger = ledger
        self._runs = runs
        self._runner = runner
        self._start_gate = start_gate
        self._judge_launcher = judge_launcher or self._launch_auditor
        self._poll_seconds = poll_seconds

    async def prove(self, plan_id: str) -> None:
        """Decide every ingested patch of the plan, one after the other.

        Once a step does not fit the cap no later step starts, and every undecided patch is
        settled with the cap as its reason.
        """
        plan = await asyncio.to_thread(self._store.get_audit_patch_plan, plan_id)
        patches = await asyncio.to_thread(self._store.list_audit_patches, plan_id=plan_id)
        cap_reached: str | None = None
        for patch in patches:
            if patch["status"] not in _UNDECIDED_STATUSES:
                continue
            if cap_reached is None:
                cap_reached = await self._prove_patch(known_record(plan), patch)
            else:
                await asyncio.to_thread(self._ledger.settle, patch["id"], cap_reached)

    async def _prove_patch(self, plan: dict, patch: dict) -> str | None:
        """Decide one patch; return the reason when the cap stopped it. A failure ends only it."""
        cap_reached = None
        proof = None
        try:
            proof = await asyncio.to_thread(self._proof_of, plan, patch)
            decision = await self._decision(proof)
        except SpendCapReachedError as stop:
            if proof is None:
                raise
            cap_reached = str(stop)
            decision = proof.unproven(cap_reached)
        except Exception as error:  # noqa: BLE001 - one finding never ends the others
            _logger.exception("Audit patch %s could not be proven", patch["id"])
            reason = f"the patch could not be proven: {error}"
            if proof is None:
                await asyncio.to_thread(self._ledger.settle, patch["id"], reason)
                return None
            decision = proof.unproven(reason)
        await asyncio.to_thread(
            self._store.update_audit_patch,
            patch["id"],
            status=decision.status,
            reason=decision.reason,
            decision=decision.figures,
        )
        return cap_reached

    def _proof_of(self, plan: dict, patch: dict) -> _Proof:
        finding = next(
            entry
            for entry in plan["plan"]["findings"]
            if entry["verdict_id"] == patch["verdict_id"]
        )
        installed = self._nodes.installed_node(
            patch["deep_audit_id"], finding["executions"][0]["node_run_id"]
        )
        results = patch["patch"].get("results")
        test = None
        if results:
            test = RegressionTestResult(
                passed_on_installed=results["installed"]["passed"],
                passed_on_patched=results["patched"]["passed"],
            )
        return _Proof(plan, patch, finding, installed, not installed.invokes_model(), test)

    async def _decision(self, proof: _Proof) -> PatchDecision:
        """Take the paid steps the criterion needs, and stop as soon as the patch is ruled out.

        Raises:
            SpendCapReachedError: the next step does not fit the cap.
        """
        reason = regression_test_reason(
            proof.patch["scope"],
            deterministic=proof.deterministic,
            regression_test=proof.regression_test,
        )
        if reason is not None:
            return proof.unproven(reason)
        try:
            for execution in proof.finding["executions"]:
                await self._replay(proof, execution)
                reason = unusable_replay_reason(proof.executions[-1], proof.judged_hash)
                if reason is not None:
                    return proof.unproven(reason)
            await self._judge_if_needed(proof)
        except _UndecidableError as refusal:
            return proof.unproven(str(refusal))
        decision = proof.decide()
        if decision.reason is not None and proof.judging_problems:
            problems = "; ".join(proof.judging_problems)
            decision = replace(decision, reason=f"{decision.reason} ({problems})")
        return decision

    # ------------------------------------------------------------------
    # Replay
    # ------------------------------------------------------------------

    async def _replay(self, proof: _Proof, execution: dict) -> None:
        """Replay one execution, original against patched, and add what it gave to the proof.

        Raises:
            SpendCapReachedError: the replay does not fit the cap.
            _UndecidableError: the replay was refused before its start, or did not finish.
        """
        node_run_id = execution["node_run_id"]
        patch_id = proof.patch["id"]
        step = PlannedStep(REPLAY_STEP, node_run_id, execution["replay_estimate_tokens"])
        recorded = recorded_steps(proof.patch, REPLAY_STEP).get(node_run_id)
        if recorded is not None:
            if recorded["run_id"] is None:
                raise _UndecidableError(interrupted_reason(REPLAY_STEP))
            await asyncio.to_thread(
                self._take_replay, proof, step, recorded["run_id"], recorded["comparison_id"]
            )
            return
        prepared, reply, command = await self._start_gate.start_when_open(
            lambda: self._start_replay(proof, step)
        )
        run_id, comparison_id = reply["replay_run_id"], reply["comparison_id"]
        made = [entry.comparison["id"] for entry in proof.executions if entry.comparison]
        await asyncio.to_thread(
            self._ledger.launched,
            patch_id,
            [step],
            run_id,
            comparison_id,
            comparison_ids=[*made, comparison_id],
        )
        await self._runner.run_replay(prepared.pipeline_id, run_id, command)
        await asyncio.to_thread(self._take_replay, proof, step, run_id, comparison_id)

    async def _start_replay(
        self, proof: _Proof, step: PlannedStep
    ) -> tuple[PreparedReplay, dict, list[str]]:
        """Start the replay of one execution; return it with its ids and its worker command.

        Raises:
            SpendCapReachedError: the replay does not fit the cap.
            UpgradeInProgressError: the server is being upgraded; no step is left recorded.
            _UndecidableError: the replay was refused.
        """
        node_run_id = step.key
        try:
            prepared = await asyncio.to_thread(
                self._store.prepare_node_replay,
                proof.patch["project_id"],
                node_run_id,
                proof.finding["samples_per_side"],
                {"assets": proof.patch["patch"]["assets"]},
            )
        except ReplayLaunchError as refusal:
            raise _UndecidableError(
                f"the replay of execution {node_run_id} was refused: {refusal}"
            ) from refusal
        if prepared.definition_hash_a != proof.judged_hash:
            raise _UndecidableError(
                f"a replay of execution {node_run_id} would run an original definition that is "
                "not the judged one, so it was not started"
            )
        await asyncio.to_thread(self._ledger.start, proof.plan, proof.patch["id"], [step])
        try:
            reply, command = await asyncio.to_thread(self._store.start_node_replay, prepared)
        except UpgradeInProgressError:
            await asyncio.to_thread(self._ledger.withdraw, proof.patch["id"], [step])
            raise
        return prepared, reply, command

    def _take_replay(
        self, proof: _Proof, step: PlannedStep, run_id: str, comparison_id: str
    ) -> None:
        """Record what an ended replay cost and add its comparison to the proof."""
        with self._store.open_read_connection() as conn:
            samples = conn.execute("SELECT id FROM node_runs WHERE run_id = ?", (run_id,))
            node_run_ids = [row["id"] for row in samples]
            source = conn.execute(
                "SELECT COALESCE(n.binding_profile, r.binding_profile) AS profile "
                "FROM node_runs n JOIN runs r ON r.id = n.run_id WHERE n.id = ?",
                (step.key,),
            ).fetchone()
        self._ledger.ended(proof.patch["id"], step, node_run_ids)
        comparison = self._store.get_replay_comparison(proof.patch["project_id"], comparison_id)
        proof.executions.append(ReplayedExecution(step.key, source["profile"], comparison))
        if comparison is None or comparison["status"] not in _ENDED_COMPARISON_STATUSES:
            raise _UndecidableError(
                f"the replay run of execution {step.key} ended {self._runs.status(run_id)} "
                "before its comparison was complete"
            )

    # ------------------------------------------------------------------
    # Judging
    # ------------------------------------------------------------------

    async def _judge_if_needed(self, proof: _Proof) -> None:
        """Have the auditor judge the samples when a verdict can still prove the patch.

        Raises:
            SpendCapReachedError: the judging run does not fit the cap.
            _UndecidableError: the samples cannot be judged for the scope.
        """
        sides = sides_to_judge(
            proof.patch["scope"],
            deterministic=proof.deterministic,
            tested=proof.regression_test is not None,
        )
        ruled_out = reason_without_verdicts(
            proof.patch["scope"],
            proof.judged_hash,
            proof.executions,
            deterministic=proof.deterministic,
            regression_test=proof.regression_test,
        )
        if ruled_out is not None:
            raise _UndecidableError(ruled_out)
        if sides:
            await self._judge(proof, sides)

    async def _judge(self, proof: _Proof, sides: Sequence[str]) -> None:
        workspace = proof.installed.workspace_root
        catalog = await asyncio.to_thread(load_scope_catalog, workspace)
        if catalog is None or proof.criterion_scope not in catalog:
            raise _UndecidableError(
                f"the auditor pack has no readable {proof.criterion_scope} scope to judge with"
            )
        judged = [(side, entry) for entry in proof.executions for side in sides]
        items = await asyncio.to_thread(self._judge_items, proof, judged, catalog)
        steps = [
            PlannedStep(JUDGE_STEP, _judge_key(side, entry.node_run_id), item[SPEND_ESTIMATE_KEY])
            for (side, entry), item in zip(judged, items, strict=True)
        ]
        # The judging steps of a patch share one run, so the first one names it for all.
        recorded = next(iter(recorded_steps(proof.patch, JUDGE_STEP).values()), None)
        if recorded is None:
            run_id = await self._start_gate.start_when_open(
                lambda: self._start_judging(proof, judged, items, steps)
            )
        else:
            run_id = recorded["run_id"]
        while run_id is not None and not await self._runs.ended(run_id):
            await asyncio.sleep(self._poll_seconds)
        work_list_file(workspace, WORK_LIST_DIRECTORY, proof.patch["id"]).unlink(missing_ok=True)
        if run_id is None:
            raise _UndecidableError(interrupted_reason(JUDGE_STEP))
        verdicts = await asyncio.to_thread(
            self._take_verdicts, proof, run_id, items, steps, catalog
        )
        proof.executions = [
            replace(
                entry,
                original_verdict=verdicts.get(_judge_key(SIDE_A, entry.node_run_id)),
                patched_verdict=verdicts.get(_judge_key(SIDE_B, entry.node_run_id)),
            )
            for entry in proof.executions
        ]

    async def _start_judging(
        self,
        proof: _Proof,
        judged: list[tuple[str, ReplayedExecution]],
        items: list[dict],
        steps: list[PlannedStep],
    ) -> str:
        """Start the auditor run of the items; return its id.

        Raises:
            SpendCapReachedError: the judging run does not fit the cap.
            UpgradeInProgressError: the server is being upgraded; no step is left recorded.
            _UndecidableError: the installed files are no longer the ones the samples ran from.
        """
        if proof.installed.definition_hash != proof.judged_hash:
            raise _UndecidableError(REASON_DEFINITION_CHANGED)
        patch_id = proof.patch["id"]
        sources = await asyncio.to_thread(_judged_sources, proof, items[0]["definition"])
        items = [
            {**item, "sources": sources[side]}
            for (side, _), item in zip(judged, items, strict=True)
        ]
        profile = await asyncio.to_thread(
            newest_binding_profile, self._store, [entry.node_run_id for entry in proof.executions]
        )
        remaining = await asyncio.to_thread(self._ledger.start, proof.plan, patch_id, steps)
        await asyncio.to_thread(self._store.update_audit_patch, patch_id, status="judging")
        try:
            run_id = await self._judge_launcher(proof.patch, items, remaining, profile)
        except UpgradeInProgressError:
            await asyncio.to_thread(self._ledger.withdraw, patch_id, steps)
            raise
        await asyncio.to_thread(
            self._ledger.launched, patch_id, steps, run_id, judge_run_ids=[run_id]
        )
        return run_id

    async def _launch_auditor(
        self, patch: dict, items: list[dict], cap_tokens: int, binding_profile: str | None
    ) -> str:
        """Start the registered `artalized/run-auditor` pipeline under what is left of the cap."""
        workspace = await asyncio.to_thread(self._nodes.workspace_of, patch["deep_audit_id"])
        return await self._runs.start(
            workspace,
            AUDITOR,
            work_list_file(workspace, WORK_LIST_DIRECTORY, patch["id"]),
            items,
            cap_tokens,
            binding_profile,
        )

    def _judge_items(
        self,
        proof: _Proof,
        judged: list[tuple[str, ReplayedExecution]],
        catalog: dict[str, ScopeSpec],
    ) -> list[dict]:
        """One auditor item per source execution and side, with that side's samples as executions.

        An item names neither its side nor the finding, so the auditor judges the samples alone.
        The texts the side ran from are added when the auditor run is started.
        """
        scope = proof.criterion_scope
        # The approved judging figure, shared evenly by the sessions it was estimated for.
        sessions = proof.finding["judging_sessions"]
        estimate = proof.finding["estimate"]["judging_tokens"] // max(sessions, 1)
        items = []
        with self._store.open_read_connection() as conn:
            source = conn.execute(
                "SELECT * FROM node_runs WHERE id = ?", (proof.executions[0].node_run_id,)
            ).fetchone()
            definition = DeepAuditPlanner.execution_definition(conn, source)
            for position, (side, entry) in enumerate(judged, start=1):
                comparison = known_record(entry.comparison)
                executions = [
                    self._sample_wire(conn, sample["node_run_id"])
                    for sample in comparison["samples"]
                    if sample["side"] == side and sample["node_run_id"] is not None
                ]
                items.append(
                    {
                        "item_id": f"samples-{position}",
                        "node_identity": proof.patch["node_identity"],
                        "node_type": source["node_type"],
                        "definition_hash": comparison[f"definition_hash_{side}"],
                        "definition": definition,
                        "executions": executions,
                        "scopes": [{"scope": scope, "scope_version": catalog[scope].version}],
                        "withheld_scopes": [],
                        "baseline": None,
                        "citations": [c for wire in executions for c in wire["citations"]],
                        SPEND_ESTIMATE_KEY: estimate,
                    }
                )
        return items

    def _sample_wire(self, conn: sqlite3.Connection, node_run_id: str) -> dict:
        record = self._evidence.of_execution(conn, node_run_id)
        return {
            "node_run_id": node_run_id,
            "evidence": record.evidence,
            "citations": record.citations,
        }

    def _take_verdicts(
        self,
        proof: _Proof,
        run_id: str,
        items: list[dict],
        steps: list[PlannedStep],
        catalog: dict[str, ScopeSpec],
    ) -> dict[str, dict]:
        """Record what each session cost; return `{step key: verdict}` of the usable answers."""
        branches: dict[int, list[dict]] = {}
        for branch in self._runs.branches(run_id, AUDIT_ITEM_SHORT_ID):
            if branch["index"] is not None:
                branches.setdefault(branch["index"], []).append(branch)
        verdicts = {}
        for index, (item, step) in enumerate(zip(items, steps, strict=True)):
            rows = branches.get(index, [])
            self._ledger.ended(
                proof.patch["id"], step, [row["id"] for row in rows if row["status"] != "skipped"]
            )
            try:
                verdicts[step.key] = _verdict_of(
                    rows[-1] if rows else None, item, catalog, self._runs.status(run_id)
                )
            except InvalidVerdictError as error:
                side, node_run_id = step.key.split(":", 1)
                proof.judging_problems.append(f"{_SIDE_NAMES[side]} side of {node_run_id}: {error}")
        return verdicts


def _judge_key(side: str, node_run_id: str) -> str:
    return f"{side}:{node_run_id}"


def _judged_sources(proof: _Proof, definition: dict) -> dict[str, list[dict]]:
    """The texts each side ran from: the node's own sources and every file a patch may replace."""
    installed = proof.installed
    sources = node_sources(installed.workspace_root, proof.patch["node_identity"], definition)
    known = {source.file.resolve() for source in sources if source.file is not None}
    patchable = installed.patchable_files()
    for file in patchable.values():
        if file.path.resolve() not in known:
            text = file.path.read_bytes().decode("utf-8")
            sources.append(NodeSource(file.kind, file.pack_path or file.name, text, file.path))
    replaced: dict[Path, str] = {
        patchable[name].path.resolve(): content
        for name, content in proof.patch["patch"]["assets"].items()
    }
    patched = [
        replace(source, content=replaced[source.file.resolve()])
        if source.file is not None and source.file.resolve() in replaced
        else source
        for source in sources
    ]
    return {
        side: [{**source.to_plan(), "text": source.text} for source in texts]
        for side, texts in ((SIDE_A, sources), (SIDE_B, patched))
    }


def _verdict_of(
    branch: dict | None, item: dict, catalog: dict[str, ScopeSpec], run_status: str
) -> dict:
    """The auditor's verdict on one item.

    Raises:
        InvalidVerdictError: the session gave no valid verdict; the message says why.
    """
    if branch is None:
        raise InvalidVerdictError(f"the auditor run ended {run_status} without judging it")
    if branch["status"] != "completed":
        raise InvalidVerdictError(
            f"the auditor session ended {branch['status']}: "
            f"{branch['failure_reason'] or 'no reason recorded'}"
        )
    scope = item["scopes"][0]["scope"]
    result = validate_item_response(extract_verdict_object(branch["output"]), item, catalog)[scope]
    if isinstance(result, InvalidVerdictError):
        raise result
    return {"verdict": result.verdict, "severity": result.severity, "reason": result.reason}
