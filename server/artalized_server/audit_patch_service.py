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

"""Audit patches: approval, authoring, ingest and proof (REQ-PIPELINE-109).

`AuditPatchService.approve` is the only way a patch plan spends tokens: it is the one caller of
`_dispatch_authoring`. A person approves a stored plan, optionally dropping findings or lowering the
cap. The findings are checked again first, and one whose node changed since the plan is recorded as
not patched instead of being paid for.

The approved work list goes to the `artalized:audit-patch-author` pipeline as one capped run. That
pipeline returns the edits as data; the check of the file names here is the authoritative one, and
the patched copy is written under the author run's directory in the patch's own scope. The installed
pack, the work tree and the audited runs are only read. `AuditPatchProver` then replays, judges and
decides each ingested patch under the same cap, and `AuditPatchPublisher` writes the finding of each
proven one and offers it to the repair integration.

`AuditPatchService.resume` picks up the plans of an earlier server lifetime. What a started step left
behind is used, a step whose run was never recorded ends its patch, and no started step is paid twice.
A proven patch without a published finding gets it then.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
import sqlite3
from collections.abc import Awaitable, Callable, Coroutine
from pathlib import Path

from artalized_pipeline.audit_model import SPEND_ESTIMATE_KEY
from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields
from artalized_pipeline.patched_assets import patched_copy_directory
from artalized_pipeline.replay_executor import (
    ReplayPatch,
    replay_upstream_input,
    write_patch_files,
)
from artalized_pipeline.runner import render_invoke_args

from .audit_patch import (
    PATCH_PROVEN,
    REASON_DEFINITION_CHANGED,
    AuditPatchPlanError,
    AuditPatchPlanner,
    BuiltAuditPatchPlan,
)
from .audit_patch_ledger import (
    AUTHOR_STEP,
    AuditPatchLedger,
    PlannedStep,
    cap_reason,
    interrupted_reason,
)
from .audit_patch_listing import AuditPatchListing
from .audit_patch_nodes import InstalledNode, InstalledNodeLocator, newest_binding_profile
from .audit_patch_proof import (
    WORK_LIST_DIRECTORY,
    AuditPatchProver,
    JudgeLauncher,
)
from .audit_patch_publisher import AuditPatchPublisher, OfferFinding
from .capped_pack_run import (
    CappedPackRuns,
    PackPipeline,
    PackRunUnavailableError,
    work_list_file,
)
from .deep_audit import DeepAuditPlanner
from .deep_audit_evidence import DeepAuditEvidence
from .node_history import resolved_inputs
from .plan_approval import ApprovalProblem, checked_approval
from .registry import PipelineRegistry
from .run_monitor import (
    AUDIT_PATCH_IN_PROGRESS_STATUSES,
    NewAuditPatch,
    RunMonitorStore,
    known_record,
)
from .run_start_gate import RunStartGate, UpgradeInProgressError

_logger = logging.getLogger(__name__)

_POLL_SECONDS = 0.5
AUTHOR = PackPipeline("artalized", "audit-patch-author", "patch_items_file")
AUTHOR_SHORT_ID = "author"
VERIFY_SHORT_ID = "verify"

# What the verify node says about a usable patch besides its edits; stored with them.
_VERIFIED_FIELDS = ("reason", "regression_test", "absent_reason", "results")

# Called with the plan record, the work list (one item per finding), the approved cap in tokens
# and the binding profile of the audited executions; returns the author run's id.
AuthorLauncher = Callable[[dict, list[dict], int, str | None], Awaitable[str]]


class AuditPatchApprovalError(ValueError):
    """An approval was refused; `field` names the argument at fault."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


class UnusableEditError(ValueError):
    """The authored edits cannot become a patched copy; the message is the reason."""


class AuditPatchService:
    """Approves a stored patch plan, has the patches authored and proven, and settles each one."""

    def __init__(
        self,
        run_monitor: RunMonitorStore,
        registry: PipelineRegistry,
        runner,
        db_path: Path,
        *,
        author_launcher: AuthorLauncher | None = None,
        judge_launcher: JudgeLauncher | None = None,
        offer_finding: OfferFinding,
        start_gate: RunStartGate,
        poll_seconds: float = _POLL_SECONDS,
    ) -> None:
        self._store = run_monitor
        self._blob_root = blob_root_for(db_path)
        self._planner = AuditPatchPlanner(run_monitor, db_path)
        self._nodes = InstalledNodeLocator(run_monitor)
        self._evidence = DeepAuditEvidence(run_monitor, db_path)
        self._author_launcher = author_launcher or self._launch_author
        self._poll_seconds = poll_seconds
        self._approval_lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()
        self._runs = CappedPackRuns(run_monitor, registry, runner, self._track)
        self._ledger = AuditPatchLedger(run_monitor)
        self._prover = AuditPatchProver(
            run_monitor,
            self._nodes,
            self._evidence,
            self._ledger,
            self._runs,
            runner,
            start_gate=start_gate,
            judge_launcher=judge_launcher,
            poll_seconds=poll_seconds,
        )
        self._publisher = AuditPatchPublisher(run_monitor, self._nodes, db_path, offer_finding)
        self._listing = AuditPatchListing(run_monitor, db_path)

    # ------------------------------------------------------------------
    # Entry points
    # ------------------------------------------------------------------

    async def plan(self, project_id: str, deep_audit_id: str, verdict_ids: list[str]) -> dict:
        """Build and store a proposed plan for the selected verdicts; no model is called.

        Raises:
            AuditPatchPlanError: see `AuditPatchPlanner.build`.
        """
        return await asyncio.to_thread(self._planner.plan, project_id, deep_audit_id, verdict_ids)

    async def get(self, plan_id: str) -> dict | None:
        """The stored plan with its patches, see `AuditPatchListing.details`; None when unknown."""
        return await asyncio.to_thread(self._read, plan_id)

    async def list_patches(
        self, project_id: str, *, deep_audit_id: str | None = None, run_id: str | None = None
    ) -> list[dict]:
        """The project's patches of a deep audit or of a run, see `AuditPatchListing.entries`."""
        return await asyncio.to_thread(self._listing.entries, project_id, deep_audit_id, run_id)

    def _read(self, plan_id: str) -> dict | None:
        record = self._store.get_audit_patch_plan(plan_id)
        if record is not None:
            record["patches"] = self._listing.details(plan_id)
        return record

    async def approve(
        self, plan_id: str, *, drop: list[str] | None = None, cap_tokens: int | None = None
    ) -> dict:
        """Approve a proposed plan and start its author run; return the running plan.

        `drop` names the verdicts to leave out and `cap_tokens` lowers the cap, which is
        otherwise the estimate of the findings that are patched. A finding that can no longer be
        patched as planned gets its `not_patched` row and costs nothing.

        Raises:
            AuditPatchApprovalError: the plan is unknown or not proposed, an argument is
                malformed, a verdict got a patch since the plan, or nothing is left to patch.
                The plan stays as it was.
            PackRunUnavailableError: the author run was not started; the plan is marked failed.
            UpgradeInProgressError: the server is being upgraded; the plan stays proposed.
        """
        async with self._approval_lock:
            record = await asyncio.to_thread(self._store.get_audit_patch_plan, plan_id)
            dropped, remaining = _validated_request(record, drop, cap_tokens)
            record = known_record(record)
            built = await asyncio.to_thread(self._rebuild, record, remaining)
            if cap_tokens is None:
                cap_tokens = sum(
                    finding["estimate_tokens"]
                    for finding in record["plan"]["findings"]
                    if finding["verdict_id"] in built.installed
                )
            approved = await asyncio.to_thread(
                self._store.update_audit_patch_plan,
                plan_id,
                status="approved",
                approved_cap_tokens=cap_tokens,
                dropped=dropped,
            )
            return await self._dispatch_authoring(known_record(approved), built)

    async def resume(self) -> None:
        """Pick up the plans a previous server lifetime left approved or running.

        Call it after the runs of that lifetime were settled (`recover_orphaned_runs`). Each plan
        is handled on its own and never keeps the server from starting.
        """
        running = await asyncio.to_thread(self._store.list_audit_patch_plans, status="running")
        for plan in await asyncio.to_thread(self._store.list_audit_patch_plans, status="approved"):
            try:
                adopted = await asyncio.to_thread(self._settle_dispatch, plan)
            except Exception:  # noqa: BLE001 - one plan never blocks the server start
                _logger.exception("Audit-patch plan %s cannot be resumed", plan["id"])
            else:
                running.extend([adopted] if adopted is not None else [])
        self._track(self._publish_left_behind({plan["id"] for plan in running}))
        for plan in running:
            self._track(self._complete(plan["id"], plan["author_run_id"]))

    async def wait_idle(self) -> None:
        """Wait until every started plan has been settled (tests and orderly shutdown)."""
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    def _track(self, coroutine: Coroutine) -> None:
        task = asyncio.get_running_loop().create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # ------------------------------------------------------------------
    # Approval
    # ------------------------------------------------------------------

    def _rebuild(self, record: dict, verdict_ids: list[str]) -> BuiltAuditPatchPlan:
        """Check the approved findings again, against what is installed and stored now."""
        try:
            built = self._planner.build(record["project_id"], record["deep_audit_id"], verdict_ids)
        except AuditPatchPlanError as error:
            raise AuditPatchApprovalError("plan_id", str(error)) from error
        if not built.installed:
            reasons = "; ".join(
                f"{entry['verdict_id']}: {entry['reason']}" for entry in built.plan["not_patched"]
            )
            raise AuditPatchApprovalError(
                "plan_id", f"the plan has nothing left to patch: {reasons}"
            )
        return built

    # ------------------------------------------------------------------
    # Dispatch (its only caller is `approve`)
    # ------------------------------------------------------------------

    async def _dispatch_authoring(self, record: dict, built: BuiltAuditPatchPlan) -> dict:
        """Create the patch rows, start the author run and mark the plan running.

        The one failure boundary of the step: whatever goes wrong before the plan is running
        marks it failed and settles its patches with the reason. Only a server upgrade does not:
        it passes, so the plan is proposed again and can be approved afterwards.

        Raises:
            PackRunUnavailableError: the author run was not started.
            UpgradeInProgressError: the server is being upgraded.
        """
        try:
            patches = await asyncio.to_thread(self._create_patches, record["id"], built)
            items = await asyncio.to_thread(self._build_items, record, built, patches)
            profile = await asyncio.to_thread(self._binding_profile_of, items)
            author_run_id = await self._author_launcher(
                record, items, record["approved_cap_tokens"], profile
            )
            running = await asyncio.to_thread(
                self._record_author_run, record["id"], items, author_run_id
            )
        except UpgradeInProgressError:
            await asyncio.to_thread(self._propose_again, record)
            raise
        except Exception as error:
            await asyncio.to_thread(self._fail, record["id"], str(error))
            if isinstance(error, PackRunUnavailableError):
                raise
            _logger.exception("Audit-patch plan %s could not be dispatched", record["id"])
            raise PackRunUnavailableError(f"the author run was not started: {error}") from error
        self._track(self._complete(record["id"], author_run_id))
        return running

    def _propose_again(self, record: dict) -> None:
        """Undo an approval whose author run was refused before anything started."""
        self._store.withdraw_audit_patch_approval(
            record["id"], [finding["verdict_id"] for finding in record["plan"]["findings"]]
        )
        self._remove_work_list(record)

    def _create_patches(self, plan_id: str, built: BuiltAuditPatchPlan) -> dict[str, dict]:
        """One row per approved finding; returns the rows to author by verdict id."""
        rows = self._store.create_audit_patches(
            plan_id,
            [
                NewAuditPatch(
                    entry["verdict_id"],
                    entry["node_identity"],
                    entry["scope"],
                    entry["judged_definition_hash"],
                    status="not_patched" if "reason" in entry else "authoring",
                    reason=entry.get("reason"),
                )
                for entry in [*built.plan["findings"], *built.plan["not_patched"]]
            ],
        )
        return {row["verdict_id"]: row for row in rows if row["status"] == "authoring"}

    def _record_author_run(self, plan_id: str, items: list[dict], author_run_id: str) -> dict:
        """Name the run on its patches, then on the plan: a plan that names it is complete."""
        for item in items:
            self._ledger.launched(
                item["patch_id"], [_author_step(item)], author_run_id, author_run_id=author_run_id
            )
        return known_record(
            self._store.update_audit_patch_plan(
                plan_id, status="running", author_run_id=author_run_id
            )
        )

    def _build_items(
        self, record: dict, built: BuiltAuditPatchPlan, patches: dict[str, dict]
    ) -> list[dict]:
        """The work list in patch order, with the start of each authoring step recorded.

        A finding whose item cannot be built, or whose authoring alone exceeds the cap, is settled
        alone. The engine holds the sessions of the run to the cap together.

        Raises:
            PackRunUnavailableError: no finding is left to author.
        """
        planned = {finding["verdict_id"]: finding for finding in record["plan"]["findings"]}
        cap_tokens = record["approved_cap_tokens"]
        items = []
        problem = ""
        with self._store.open_read_connection() as conn:
            for verdict_id, patch in patches.items():
                finding = planned[verdict_id]
                estimate = finding["estimate"]["authoring_tokens"]
                if estimate > cap_tokens:
                    problem = cap_reason(0, AUTHOR_STEP, estimate, cap_tokens)
                    self._ledger.settle(patch["id"], problem)
                    continue
                try:
                    items.append(
                        self._author_item(conn, patch["id"], finding, built.installed[verdict_id])
                    )
                except Exception as error:  # noqa: BLE001 - one finding never ends the others
                    _logger.exception("No author item for audit patch %s", patch["id"])
                    problem = f"the finding could not be handed to the author: {error}"
                    self._ledger.settle(patch["id"], problem)
        if not items:
            raise PackRunUnavailableError(problem)
        for item in items:
            self._ledger.record_starting(item["patch_id"], [_author_step(item)])
        return items

    def _author_item(
        self, conn: sqlite3.Connection, patch_id: str, finding: dict, installed: InstalledNode
    ) -> dict:
        """One finding as the author pipeline reads it."""
        node = installed.node
        files = installed.patchable_files()
        rows = [
            conn.execute(
                "SELECT * FROM node_runs WHERE id = ?", (execution["node_run_id"],)
            ).fetchone()
            for execution in finding["executions"]
        ]
        return {
            "patch_id": patch_id,
            "node_identity": finding["node_identity"],
            "node_type": finding["node_type"],
            "side_effects": node.side_effects.value,
            "scope": finding["scope"],
            "finding": {"reason": finding["finding"], "proposal": finding["proposal"]},
            "definition": {
                **DeepAuditPlanner.execution_definition(conn, rows[0]),
                "id": node.id,
                "interpreter": node.interpreter.value if node.interpreter is not None else None,
            },
            "allowed_files": list(files),
            "files": [
                {
                    "name": file.name,
                    "kind": file.kind,
                    "pack_path": file.pack_path,
                    "installed_path": str(file.path),
                    "content": file.path.read_bytes().decode("utf-8"),
                }
                for file in files.values()
            ],
            "executions": [self._execution_wire(conn, row, installed) for row in rows],
            SPEND_ESTIMATE_KEY: finding["estimate"]["authoring_tokens"],
        }

    def _execution_wire(
        self, conn: sqlite3.Connection, row: sqlite3.Row, installed: InstalledNode
    ) -> dict:
        """One recorded execution: what the node received, what it returned and the evidence.

        The inputs are the redacted ones: they reach a model session and the regression test,
        which is merged into the owning repository.
        """
        node = installed.node
        inputs = resolved_inputs(conn, row, self._blob_root) or {}
        arguments = []
        if node.invoke_config is not None:
            arguments = render_invoke_args(node.invoke_config.args, inputs, node.id)
        return {
            "node_run_id": row["id"],
            "resolved_inputs": inputs,
            "stdin": replay_upstream_input(node, inputs),
            "arguments": arguments,
            "output": resolve_blob_fields(self._blob_root, dict(row), ("output",))["output"],
            "evidence": self._evidence.of_execution(conn, row["id"]).evidence,
            "declared_output_keys": sorted({*node.output_schema, *node.stdout_output_keys}),
            "stdout_output_keys": sorted(node.stdout_output_keys),
        }

    def _binding_profile_of(self, items: list[dict]) -> str | None:
        return newest_binding_profile(
            self._store,
            [execution["node_run_id"] for item in items for execution in item["executions"]],
        )

    async def _launch_author(
        self, record: dict, items: list[dict], cap_tokens: int, binding_profile: str | None
    ) -> str:
        """Start the registered `artalized/audit-patch-author` pipeline under the approved cap."""
        workspace = await asyncio.to_thread(self._nodes.workspace_of, record["deep_audit_id"])
        return await self._runs.start(
            workspace,
            AUTHOR,
            work_list_file(workspace, WORK_LIST_DIRECTORY, record["id"]),
            items,
            cap_tokens,
            binding_profile,
        )

    # ------------------------------------------------------------------
    # Settling
    # ------------------------------------------------------------------

    def _in_progress(self, plan_id: str) -> list[dict]:
        return [
            patch
            for patch in self._store.list_audit_patches(plan_id=plan_id)
            if patch["status"] in AUDIT_PATCH_IN_PROGRESS_STATUSES
        ]

    def _fail(self, plan_id: str, reason: str) -> None:
        for patch in self._in_progress(plan_id):
            self._ledger.settle(patch["id"], reason)
        self._store.update_audit_patch_plan(plan_id, status="failed", status_reason=reason)

    def _settle_dispatch(self, plan: dict) -> dict | None:
        """Settle a dispatch the server's end interrupted.

        Returns the plan as running when a patch names the author run, whose results can then be
        ingested; None when no run was recorded and the plan has failed.
        """
        reason = interrupted_reason(AUTHOR_STEP)
        patches = self._store.list_audit_patches(plan_id=plan["id"])
        if not patches:
            approved = [
                finding
                for finding in plan["plan"]["findings"]
                if finding["verdict_id"] not in plan["dropped"]
            ]
            self._create_settled(plan["id"], approved, reason)
        author_run_id = next(
            (patch["author_run_id"] for patch in patches if patch["author_run_id"]), None
        )
        if author_run_id is None:
            self._fail(plan["id"], reason)
            self._remove_work_list(plan)
            return None
        for patch in self._in_progress(plan["id"]):
            if patch["author_run_id"] is None:
                self._ledger.settle(patch["id"], reason)
        return self._store.update_audit_patch_plan(
            plan["id"], status="running", author_run_id=author_run_id
        )

    def _remove_work_list(self, plan: dict) -> None:
        workspace = self._nodes.workspace_of(plan["deep_audit_id"])
        work_list_file(workspace, WORK_LIST_DIRECTORY, plan["id"]).unlink(missing_ok=True)

    def _create_settled(self, plan_id: str, findings: list[dict], reason: str) -> None:
        self._store.create_audit_patches(
            plan_id,
            [
                NewAuditPatch(
                    finding["verdict_id"],
                    finding["node_identity"],
                    finding["scope"],
                    finding["judged_definition_hash"],
                    status="not_patched",
                    reason=reason,
                )
                for finding in findings
            ],
        )

    # ------------------------------------------------------------------
    # Completion: await the author run, ingest its patches, prove them
    # ------------------------------------------------------------------

    async def _complete(self, plan_id: str, author_run_id: str) -> None:
        try:
            while not await self._runs.ended(author_run_id):
                await asyncio.sleep(self._poll_seconds)
            await asyncio.to_thread(self._ingest, plan_id, author_run_id)
            await self._prover.prove(plan_id)
            proven = await asyncio.to_thread(
                self._store.list_audit_patches, plan_id=plan_id, status=PATCH_PROVEN
            )
            await self._publisher.publish(proven)
            await asyncio.to_thread(self._finish, plan_id, author_run_id)
        except Exception as error:  # noqa: BLE001 - the plan has to end with a reason
            _logger.exception("Audit-patch plan %s failed", plan_id)
            await asyncio.to_thread(self._fail, plan_id, f"audit patch error: {error}")

    def _ingest(self, plan_id: str, author_run_id: str) -> None:
        """Take over each authored patch, or settle it with the reason there is none."""
        record = known_record(self._store.get_audit_patch_plan(plan_id))
        workspace = self._nodes.workspace_of(record["deep_audit_id"])
        work_list_file(workspace, WORK_LIST_DIRECTORY, plan_id).unlink(missing_ok=True)
        # The work list held exactly the patches that name the run, in this order.
        patches = [
            patch
            for patch in self._store.list_audit_patches(plan_id=plan_id)
            if patch["author_run_id"] == author_run_id
        ]
        results = self._verified_results(author_run_id)
        reasons = self._session_reasons(author_run_id)
        run_status = self._runs.status(author_run_id)
        default_reason = (
            "the author run holds no result for this finding"
            if run_status == "completed"
            else f"the author run ended {run_status} before this finding was patched"
        )
        executions = {
            finding["verdict_id"]: finding["executions"][0]["node_run_id"]
            for finding in record["plan"]["findings"]
        }
        sessions: dict[int, list[str]] = {}
        for branch in self._runs.branches(author_run_id, AUTHOR_SHORT_ID):
            if branch["index"] is not None and branch["status"] != "skipped":
                sessions.setdefault(branch["index"], []).append(branch["id"])
        for index, patch in enumerate(patches):
            if patch["status"] != "authoring":
                continue
            for step in patch["steps"]:
                planned = PlannedStep(step["kind"], step["key"], step["estimate_tokens"])
                self._ledger.ended(patch["id"], planned, sessions.get(index, []))
            result = results.get(patch["id"])
            if result is None:
                self._ledger.settle(patch["id"], reasons.get(index, default_reason))
            elif not result.get("usable"):
                self._ledger.settle(
                    patch["id"], result.get("reason") or "the author returned no usable edit"
                )
            else:
                self._ingest_patch(patch, result, workspace, executions[patch["verdict_id"]])

    def _ingest_patch(self, patch: dict, result: dict, workspace: Path, node_run_id: str) -> None:
        """Check the edits, write the patched copy and store it; one failure ends no other patch."""
        directory = None
        try:
            installed = self._nodes.installed_node(patch["deep_audit_id"], node_run_id)
            assets = _checked_assets(result.get("edits"), installed, patch)
            directory = patched_copy_directory(
                workspace, patch["author_run_id"], installed.node.id, patch["id"]
            )
            write_patch_files(ReplayPatch(assets=assets), directory)
            verified = {name: result[name] for name in _VERIFIED_FIELDS if name in result}
            self._store.update_audit_patch(
                patch["id"], status="replaying", patch={"assets": assets, **verified}
            )
        except Exception as error:  # noqa: BLE001 - one finding never ends the others
            if not isinstance(error, UnusableEditError):
                _logger.exception("Audit patch %s could not be ingested", patch["id"])
            if directory is not None:
                shutil.rmtree(directory, ignore_errors=True)
            self._ledger.settle(patch["id"], str(error))

    def _verified_results(self, author_run_id: str) -> dict[str, dict]:
        """`{patch id: outputs}` of the completed verify nodes of the author run."""
        results = {}
        for row in self._runs.branches(author_run_id, VERIFY_SHORT_ID):
            if row["status"] == "completed" and row["output"]:
                outputs = json.loads(row["output"])
                results[outputs["patch_id"]] = outputs
        return results

    def _session_reasons(self, author_run_id: str) -> dict[int, str]:
        """`{item index: reason}` of the branches whose author or verify node did not complete.

        The author's reason wins, because the verify node of such a branch is skipped only as its
        consequence.
        """
        reasons: dict[int, str] = {}
        for short_id in (AUTHOR_SHORT_ID, VERIFY_SHORT_ID):
            for row in self._runs.branches(author_run_id, short_id):
                if row["index"] is not None and row["status"] != "completed":
                    recorded = row["failure_reason"] or "no reason recorded"
                    reason = (
                        recorded
                        if row["status"] == "skipped"
                        else f"the {short_id} step ended {row['status']}: {recorded}"
                    )
                    reasons.setdefault(row["index"], reason)
        return reasons

    async def _publish_left_behind(self, running: set[str]) -> None:
        """Publish what an earlier lifetime proved; a plan still running publishes its own."""
        proven = await asyncio.to_thread(self._store.list_audit_patches, status=PATCH_PROVEN)
        await self._publisher.publish(
            [patch for patch in proven if patch["plan_id"] not in running]
        )

    def _finish(self, plan_id: str, author_run_id: str) -> None:
        """Close the plan, whose patches are all settled.

        An author run that did not complete fails the plan only when it left no patch to prove.
        """
        run_status = self._runs.status(author_run_id)
        ingested = any(
            patch["patch"] is not None for patch in self._store.list_audit_patches(plan_id=plan_id)
        )
        failed = run_status != "completed" and not ingested
        self._store.update_audit_patch_plan(
            plan_id,
            status="failed" if failed else "completed",
            status_reason=f"the author run ended {run_status}" if failed else None,
        )


def _author_step(item: dict) -> PlannedStep:
    return PlannedStep(AUTHOR_STEP, item["patch_id"], item[SPEND_ESTIMATE_KEY])


def _validated_request(
    record: dict | None, drop: list[str] | None, cap_tokens: int | None
) -> tuple[list[str], list[str]]:
    """Check an approval against the stored plan; return the dropped and the remaining verdicts."""
    if record is None:
        raise AuditPatchApprovalError("plan_id", "no such audit-patch plan")
    estimates = {
        finding["verdict_id"]: finding["estimate_tokens"] for finding in record["plan"]["findings"]
    }
    try:
        return checked_approval(
            record["status"],
            estimates,
            drop,
            cap_tokens,
            entry_name="verdict",
            key_names="verdict ids",
        )
    except ApprovalProblem as problem:
        raise AuditPatchApprovalError(problem.field or "plan_id", str(problem)) from problem


def _checked_assets(edits: object, installed: InstalledNode, patch: dict) -> dict[str, str]:
    """The edits as the assets of a patched copy, once every name is one the node may replace.

    Raises:
        UnusableEditError: the node changed, or the edits are none, no text or name another file.
    """
    if installed.definition_hash != patch["judged_definition_hash"]:
        raise UnusableEditError(REASON_DEFINITION_CHANGED)
    if not isinstance(edits, dict) or not edits:
        raise UnusableEditError("the author returned no usable edit")
    refused = sorted(set(edits) - set(installed.patchable_files()))
    if refused:
        raise UnusableEditError(f"the patch names files it may not replace: {', '.join(refused)}")
    if not all(isinstance(content, str) for content in edits.values()):
        raise UnusableEditError("the new content of a file is no text")
    return edits
