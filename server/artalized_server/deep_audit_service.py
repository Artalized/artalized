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

"""Deep audit: approval, dispatch, ingest, cost and coverage (REQ-PIPELINE-152).

`DeepAuditService.approve` is the only way a deep audit spends tokens: it is the one caller of
`_dispatch_approved`, and nothing else (no trigger option, schedule or default) reaches it.
A person approves a stored plan, optionally dropping nodes or lowering the cap. When the
audited history changed since the plan was built the approval is refused and a rebuilt plan is
returned instead, so what is approved is what is spent on.

The approved work list goes to the registered `run-auditor` pipeline as a run of its own, with
the cap on the run row (the engine enforces it before each session). When that run ends each
auditor node run is validated with the validators of `run_audit.py`, its verdicts stored with
the deep audit's id and every execution it judged, and its measured tokens recorded on the deep
audit only -- never on an audited run.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from artalized_pipeline.history_blobs import blob_root_for

from .audit_verdicts import (
    DeepVerdict,
    latest_deep_verdicts_by_definition,
    list_deep_verdicts_for_deep_audit,
)
from .capped_pack_run import (
    CappedPackRuns,
    PackPipeline,
    PackRunUnavailableError,
    work_list_file,
)
from .deep_audit import (
    DEEP_AUDIT_COST_COLUMNS,
    DEEP_AUDIT_MODEL_TIER,
    EFFICIENCY_SCOPE,
    BuiltPlan,
    DeepAuditPlanner,
    approved_nodes,
    current_definition_hashes,
    scope_versions,
)
from .deep_audit_evidence import DeepAuditEvidence, node_sources
from .node_analytics import definition_hash_aggregates
from .node_history import NodeHistoryQueryError, resolved_inputs
from .plan_approval import ApprovalProblem, checked_approval
from .registry import PipelineNotFoundError, PipelineRegistry
from .run_audit import (
    AUDIT_ITEM_SHORT_ID,
    AUDITOR_BINDING_STEM,
    AUDITOR_PACK,
    AuditorUnavailableError,
    InvalidVerdictError,
    ScopeSpec,
    extract_verdict_object,
    load_scope_catalog,
    measured_usage,
    uncatalogued_scope_reason,
    validate_item_response,
)
from .run_monitor import RunMonitorStore, known_record
from .run_start_gate import UpgradeInProgressError

_logger = logging.getLogger(__name__)

_POLL_SECONDS = 0.5
AUDITOR = PackPipeline(AUDITOR_PACK, AUDITOR_BINDING_STEM, "audit_items_file")
WORK_LIST_DIRECTORY = "deep-audit"
DEFAULT_LIST_LIMIT = 20
MAX_LIST_LIMIT = 100

# Called with the plan record, the work list (one wire item per node), the approved cap in
# tokens and the binding profile the auditor runs under; returns the auditor run's id.
DeepAuditLauncher = Callable[[dict, list[dict], int, str | None], Awaitable[str]]


class DeepAuditApprovalError(ValueError):
    """An approval was refused; `field` names the argument at fault."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


@dataclass(frozen=True)
class ApprovalOutcome:
    """The result of `approve`: the running plan, or a rebuilt plan that supersedes the old one."""

    status: str
    plan: dict


def _total_measured_tokens(costs: list[dict]) -> int | None:
    """The tokens every session reported, or None when no session reported any."""
    measured = [
        cost[column]
        for cost in costs
        for column in DEEP_AUDIT_COST_COLUMNS
        if cost[column] is not None
    ]
    return sum(measured) if measured else None


class DeepAuditService:
    """Approves a stored deep-audit plan, runs it on the auditor pipeline and ingests the result."""

    def __init__(
        self,
        run_monitor: RunMonitorStore,
        registry: PipelineRegistry,
        runner,
        db_path: Path,
        *,
        launcher: DeepAuditLauncher | None = None,
        poll_seconds: float = _POLL_SECONDS,
    ) -> None:
        self._store = run_monitor
        self._registry = registry
        self._runner = runner
        self._db_path = db_path
        self._planner = DeepAuditPlanner(run_monitor, db_path)
        self._evidence = DeepAuditEvidence(run_monitor, db_path)
        self._launcher = launcher if launcher is not None else self._launch_auditor
        self._poll_seconds = poll_seconds
        self._approval_lock: asyncio.Lock | None = None
        self._tasks: set[asyncio.Task] = set()
        self._runs = CappedPackRuns(run_monitor, registry, runner, self._track)

    # ------------------------------------------------------------------
    # Entry points
    # ------------------------------------------------------------------

    async def plan(
        self,
        project_id: str,
        pipeline_id: str,
        *,
        nodes: list[str] | None = None,
        suspects: bool = False,
        rejudge: list[str] | None = None,
        last_runs: int | None = None,
    ) -> dict:
        """Build and store a proposed plan for a pipeline; no model is called.

        Raises:
            DeepAuditPlanError: a node list is malformed, or neither `nodes` nor `suspects`
                selects a node.
            AuditorUnavailableError: the audited pipeline is no longer registered.
        """
        workspace = await self._workspace_of({"pipeline_id": pipeline_id})
        return await asyncio.to_thread(
            self._planner.plan,
            project_id,
            pipeline_id,
            workspace,
            nodes=nodes,
            suspects=suspects,
            rejudge=rejudge,
            last_runs=last_runs,
        )

    async def get(self, deep_audit_id: str) -> dict | None:
        """The stored plan with its measured cost, its verdicts and what was not covered."""
        return await asyncio.to_thread(self._read, deep_audit_id)

    async def list_for_pipeline(
        self, project_id: str, pipeline_id: str, limit: object = None
    ) -> dict:
        """A pipeline's newest deep audits and the deep verdicts of its nodes' current definitions.

        Reads only. A pipeline that is not in the project has neither.

        Raises:
            NodeHistoryQueryError: `limit` is not a positive integer.
        """
        wanted = DEFAULT_LIST_LIMIT if limit is None else limit
        if isinstance(wanted, bool) or not isinstance(wanted, int) or wanted < 1:
            raise NodeHistoryQueryError("limit must be a positive integer")
        try:
            workspace = await self._workspace_of({"pipeline_id": pipeline_id})
        except AuditorUnavailableError:
            workspace = None
        return await asyncio.to_thread(
            self._read_list, project_id, pipeline_id, workspace, min(wanted, MAX_LIST_LIMIT)
        )

    def _read_list(
        self, project_id: str, pipeline_id: str, workspace: Path | None, limit: int
    ) -> dict:
        # Read before the verdicts: an audit that ends in between is then listed as running, so
        # the caller asks again, and never as ended with its verdicts missing.
        summaries = [
            {
                **summary,
                "measured_tokens": _total_measured_tokens(
                    self._store.list_deep_audit_costs(summary["id"])
                ),
            }
            for summary in self._store.list_deep_audit_summaries(project_id, pipeline_id, limit)
        ]
        catalog = load_scope_catalog(workspace) if workspace is not None else None
        with self._store.open_read_connection() as conn:
            definitions = current_definition_hashes(conn, project_id, pipeline_id)
            verdicts = latest_deep_verdicts_by_definition(
                conn, sorted(set(definitions.values())), scope_versions(catalog)
            )
        return {
            "pipeline_id": pipeline_id,
            "deep_audits": summaries,
            "standing_verdicts": [
                {
                    "node_identity": identity,
                    "definition_hash": definition_hash,
                    "verdicts": verdicts[definition_hash],
                }
                for identity, definition_hash in sorted(definitions.items())
                if definition_hash in verdicts
            ],
        }

    def _read(self, deep_audit_id: str) -> dict | None:
        record = self._store.get_deep_audit_plan(deep_audit_id)
        result = None
        if record is not None:
            costs = self._store.list_deep_audit_costs(deep_audit_id)
            with self._store.open_read_connection() as conn:
                verdicts = list_deep_verdicts_for_deep_audit(conn, deep_audit_id)
            result = {
                **record,
                "costs": costs,
                "measured_tokens": _total_measured_tokens(costs),
                "verdicts": verdicts,
            }
        return result

    async def approve(
        self,
        deep_audit_id: str,
        *,
        drop: list[str] | None = None,
        cap_tokens: int | None = None,
    ) -> ApprovalOutcome:
        """Approve a proposed plan, dropping `drop` nodes and lowering the cap to `cap_tokens`.

        Returns `running` with the plan once the auditor run has started, or `superseded` with
        a rebuilt plan (a new id, nothing dispatched) when the audited history or the judged
        state of a node changed since the plan was built.

        Raises:
            DeepAuditApprovalError: the plan is unknown or not proposed, `drop` is malformed
                or names a node the plan lacks, nothing is left to judge or the cap is above
                the plan's estimate.
            AuditorUnavailableError: the auditor pipeline could not be started; the plan is
                marked failed.
            UpgradeInProgressError: the server is being upgraded; the plan stays proposed.
        """
        if self._approval_lock is None:
            self._approval_lock = asyncio.Lock()
        async with self._approval_lock:
            record = await asyncio.to_thread(self._store.get_deep_audit_plan, deep_audit_id)
            dropped, approved_cap = self._validate(record, drop, cap_tokens)
            record = known_record(record)
            workspace = await self._workspace_of(record)
            rebuilt = await asyncio.to_thread(self._rebuild_if_changed, record, workspace)
            if rebuilt is not None:
                outcome = ApprovalOutcome("superseded", rebuilt)
            else:
                approved = await asyncio.to_thread(
                    self._store.update_deep_audit_plan,
                    deep_audit_id,
                    status="approved",
                    approved_cap_tokens=approved_cap,
                    dropped_nodes=dropped,
                )
                running = await self._dispatch_approved(known_record(approved), workspace)
                outcome = ApprovalOutcome("running", running)
        return outcome

    async def resume(self) -> None:
        """Pick up the deep audits a previous server lifetime left running or half-started.

        Each plan is settled on its own: one that cannot be picked up is marked failed and
        never keeps the server from starting.
        """
        for plan in await asyncio.to_thread(self._store.list_deep_audit_plans, status="running"):
            try:
                workspace = await self._workspace_of(plan)
            except Exception as error:  # noqa: BLE001 - one plan never blocks the server start
                _logger.warning("Deep audit %s cannot be resumed: %s", plan["id"], error)
                await self._fail(plan["id"], f"the deep audit cannot be resumed: {error}")
            else:
                self._track(self._complete(plan["id"], plan["audit_run_id"], workspace))
        for plan in await asyncio.to_thread(self._store.list_deep_audit_plans, status="approved"):
            await self._fail(plan["id"], "the server stopped before the auditor run started")

    async def wait_idle(self) -> None:
        """Wait until every started deep audit has finished (tests and orderly shutdown)."""
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    # ------------------------------------------------------------------
    # Approval
    # ------------------------------------------------------------------

    @staticmethod
    def _validate(
        record: dict | None, drop: list[str] | None, cap_tokens: int | None
    ) -> tuple[list[str], int]:
        """Check an approval request against the stored plan; return the dropped nodes and cap."""
        if record is None:
            raise DeepAuditApprovalError("deep_audit_id", "no such deep-audit plan")
        estimates = {
            node["node_identity"]: node["estimate_tokens"] for node in record["plan"]["nodes"]
        }
        try:
            dropped, remaining = checked_approval(
                record["status"],
                estimates,
                drop,
                cap_tokens,
                entry_name="node",
                key_names="node identities",
            )
        except ApprovalProblem as problem:
            raise DeepAuditApprovalError(
                problem.field or "deep_audit_id", str(problem)
            ) from problem
        approved_cap = cap_tokens
        if approved_cap is None:
            approved_cap = sum(estimates[identity] for identity in remaining)
        return dropped, approved_cap

    def _rebuild_if_changed(self, record: dict, workspace: Path) -> dict | None:
        """The rebuilt plan when the audited history moved on; the old plan is then superseded."""
        built: BuiltPlan = self._planner.rebuild(record, workspace)
        rebuilt = None
        if built.evidence_fingerprint != record["evidence_fingerprint"]:
            rebuilt = self._planner.store(record["project_id"], record["pipeline_id"], built)
            self._store.update_deep_audit_plan(
                record["id"],
                status="superseded",
                superseded_by=rebuilt["id"],
                status_reason=(
                    "the audited runs, a node definition, the planned evidence or the judged state "
                    "of a node changed since the plan"
                ),
            )
        return rebuilt

    async def _workspace_of(self, record: dict) -> Path:
        try:
            pipeline = await asyncio.to_thread(self._registry.get, record["pipeline_id"])
        except PipelineNotFoundError as error:
            raise AuditorUnavailableError("the audited pipeline is no longer registered") from error
        return Path(pipeline.workspace_path)

    # ------------------------------------------------------------------
    # Dispatch (the single paid step; its only caller is `approve`)
    # ------------------------------------------------------------------

    async def _dispatch_approved(self, record: dict, workspace: Path) -> dict:
        """Hand the approved work list to the auditor pipeline and mark the plan running.

        The one failure boundary of the step: whatever goes wrong before the plan is running
        marks it failed with the reason. Only a server upgrade does not: it passes, so the plan
        is proposed again and can be approved afterwards.

        Raises:
            AuditorUnavailableError: the auditor run was not started.
            UpgradeInProgressError: the server is being upgraded.
        """
        try:
            audit_run_id = await self._start_auditor(record, workspace)
            running = await asyncio.to_thread(
                self._store.update_deep_audit_plan,
                record["id"],
                status="running",
                audit_run_id=audit_run_id,
            )
        except UpgradeInProgressError:
            await asyncio.to_thread(
                self._store.update_deep_audit_plan,
                record["id"],
                status="proposed",
                approved_cap_tokens=None,
                dropped_nodes=[],
            )
            raise
        except Exception as error:
            await self._fail(record["id"], str(error))
            if isinstance(error, AuditorUnavailableError):
                raise
            _logger.exception("Deep audit %s could not be dispatched", record["id"])
            raise AuditorUnavailableError(f"the auditor run was not started: {error}") from error
        self._track(self._complete(record["id"], audit_run_id, workspace))
        return known_record(running)

    async def _start_auditor(self, record: dict, workspace: Path) -> str:
        """Build the approved work list and start the auditor run; returns the run's id."""
        catalog = await asyncio.to_thread(load_scope_catalog, workspace)
        if catalog is None:
            raise AuditorUnavailableError("the auditor pack's scopes.json could not be read")
        items = await asyncio.to_thread(
            self._build_items, record, approved_nodes(record), catalog, workspace
        )
        profile = await asyncio.to_thread(self._binding_profile_of, record, workspace)
        return await self._launcher(record, items, record["approved_cap_tokens"], profile)

    async def _fail(self, deep_audit_id: str, reason: str) -> None:
        await asyncio.to_thread(
            self._store.update_deep_audit_plan,
            deep_audit_id,
            status="failed",
            status_reason=reason,
        )

    def _track(self, coroutine: Coroutine[Any, Any, None]) -> None:
        task = asyncio.get_running_loop().create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _binding_profile_of(self, record: dict, workspace: Path) -> str | None:
        """The profile the audited runs used, so the audit follows it (mock stays mock).

        A run row created before REQ-BUG-030 stores none; the profile the engine stamped on
        the run's node runs then answers.
        """
        run_ids = record["plan"]["audited_run_ids"]
        profile = None
        if run_ids:
            placeholders = ",".join("?" for _ in run_ids)
            with self._store.open_read_connection() as conn:
                row = (
                    conn.execute(
                        "SELECT binding_profile FROM runs WHERE binding_profile IS NOT NULL "
                        f"AND id IN ({placeholders}) ORDER BY start_timestamp DESC, rowid DESC LIMIT 1",
                        run_ids,
                    ).fetchone()
                    or conn.execute(
                        "SELECT binding_profile FROM node_runs WHERE binding_profile IS NOT NULL "
                        f"AND run_id IN ({placeholders}) "
                        "ORDER BY start_timestamp DESC, rowid DESC LIMIT 1",
                        run_ids,
                    ).fetchone()
                )
            profile = AUDITOR.supported_profile(workspace, row["binding_profile"] if row else None)
        return profile

    def _build_items(
        self, record: dict, nodes: list[dict], catalog: dict[str, ScopeSpec], workspace: Path
    ) -> list[dict]:
        """One wire item per node: its definition and sources, the executions with their evidence.

        The baseline is sent only with the efficiency scope, the one scope that reads it.
        """
        items = []
        with self._store.open_read_connection() as conn:
            for node in nodes:
                executions = [self._execution_wire(conn, entry) for entry in node["executions"]]
                baseline = None
                if EFFICIENCY_SCOPE in node["scopes"]:
                    baseline = definition_hash_aggregates(conn, node["definition_hash"])
                items.append(
                    {
                        "item_id": node["node_identity"],
                        "deep_audit_id": record["id"],
                        "node_identity": node["node_identity"],
                        "node_type": node["node_type"],
                        "definition_hash": node["definition_hash"],
                        "definition": node["definition"],
                        "sources": _source_wires(workspace, node),
                        "executions": executions,
                        "node_run_id": executions[0]["node_run_id"],
                        "scopes": [
                            {"scope": scope, "scope_version": catalog[scope].version}
                            for scope in node["scopes"]
                        ],
                        "withheld_scopes": [
                            {**entry, "scope_version": catalog[entry["scope"]].version}
                            for entry in node["withheld_scopes"]
                        ],
                        "baseline": baseline,
                        "citations": [c for entry in executions for c in entry["citations"]],
                        "estimate_tokens": node["estimate_tokens"],
                    }
                )
        return items

    def _execution_wire(self, conn: sqlite3.Connection, entry: dict) -> dict:
        record = self._evidence.of_execution(conn, entry["node_run_id"])
        return {
            "node_run_id": entry["node_run_id"],
            "run_id": entry["run_id"],
            "reason": entry["reason"],
            "evidence": record.evidence,
            "citations": record.citations,
        }

    async def _launch_auditor(
        self, record: dict, items: list[dict], cap_tokens: int, binding_profile: str | None
    ) -> str:
        """Start the registered `artalized/run-auditor` pipeline under the approved cap."""
        workspace = await self._workspace_of(record)
        try:
            return await self._runs.start(
                workspace,
                AUDITOR,
                work_list_file(workspace, WORK_LIST_DIRECTORY, record["id"]),
                items,
                cap_tokens,
                binding_profile,
            )
        except PackRunUnavailableError as error:
            raise AuditorUnavailableError(str(error)) from error

    # ------------------------------------------------------------------
    # Completion: await, ingest, settle coverage
    # ------------------------------------------------------------------

    async def _complete(self, deep_audit_id: str, audit_run_id: str, workspace: Path) -> None:
        try:
            while not await self._runs.ended(audit_run_id):
                await asyncio.sleep(self._poll_seconds)
            await asyncio.to_thread(
                work_list_file(workspace, WORK_LIST_DIRECTORY, deep_audit_id).unlink, True
            )
            catalog = await asyncio.to_thread(load_scope_catalog, workspace)
            await asyncio.to_thread(self._ingest, deep_audit_id, audit_run_id, catalog or {})
            await asyncio.to_thread(self._finish, deep_audit_id, audit_run_id)
        except Exception as error:  # noqa: BLE001 - spend measured so far stays recorded
            _logger.exception("Deep audit %s failed", deep_audit_id)
            await self._fail(deep_audit_id, f"deep audit error: {error}")

    def _ingest(self, deep_audit_id: str, audit_run_id: str, catalog: dict[str, ScopeSpec]) -> None:
        """Store the cost and the verdicts of every auditor session that started.

        Each node is settled on its own.
        """
        blob_root = blob_root_for(self._db_path)
        with self._store.open_read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM node_runs WHERE run_id = ? AND short_id = ? "
                "AND status != 'skipped' "
                "ORDER BY (status = 'completed') DESC, start_timestamp, rowid",
                (audit_run_id, AUDIT_ITEM_SHORT_ID),
            ).fetchall()
            ingested = {
                cost["audit_node_run_id"]
                for cost in self._store.list_deep_audit_costs(deep_audit_id)
            }
            handled: set[str] = set()
            for row in rows:
                item = _recorded_item(conn, row, blob_root)
                if (
                    item is None
                    or row["id"] in ingested
                    or item["node_identity"] in handled
                    or item["deep_audit_id"] != deep_audit_id
                ):
                    continue
                handled.add(item["node_identity"])
                self._ingest_item(deep_audit_id, row, item, catalog, measured_usage(conn, row))

    def _ingest_item(
        self,
        deep_audit_id: str,
        row: sqlite3.Row,
        item: dict,
        catalog: dict[str, ScopeSpec],
        usage: dict[str, int | None],
    ) -> None:
        """Store a session's cost with one verdict per scope.

        When the verdicts cannot be stored, the cost is recorded all the same and the plan
        lists the node as not covered with the reason. The cost goes to `deep_audit_costs` only.
        """
        session = {
            "audit_node_run_id": row["id"],
            "definition_hash": item["definition_hash"],
            "model_tier": DEEP_AUDIT_MODEL_TIER,
        }
        try:
            self._store.record_deep_audit_session(
                deep_audit_id,
                item["node_identity"],
                usage,
                node_run_ids=[execution["node_run_id"] for execution in item["executions"]],
                verdicts=_session_verdicts(row, item, catalog),
                evidence=item.get("citations", []),
                **session,
            )
        except Exception as error:  # noqa: BLE001 - one node never costs the others their verdicts
            _logger.exception(
                "Deep audit %s: verdicts of %s not stored", deep_audit_id, item["node_identity"]
            )
            self._store.record_deep_audit_session(
                deep_audit_id,
                item["node_identity"],
                usage,
                not_covered_reason=f"the verdicts of this node could not be stored: {error}",
                **session,
            )

    def _finish(self, deep_audit_id: str, audit_run_id: str) -> None:
        """Report what was not covered and why, and close the plan.

        The plan already lists the nodes `_ingest` could not store verdicts for. A session the
        engine refused has a skipped node run that says why; a node without either has no
        readable result, or was never reached because the auditor run ended early.
        """
        record = known_record(self._store.get_deep_audit_plan(deep_audit_id))
        auditor_status = self._runs.status(audit_run_id)
        with self._store.open_read_connection() as conn:
            verdicts = list_deep_verdicts_for_deep_audit(conn, deep_audit_id)
        settled = {entry["node_identity"] for entry in [*verdicts, *record["not_covered"]]}
        approved = approved_nodes(record)
        reasons = self._skip_reasons(audit_run_id, approved)
        default_reason = (
            "the auditor run holds no readable result for this node"
            if auditor_status == "completed"
            else f"the auditor run ended {auditor_status} before this node was judged"
        )
        not_covered = [
            *record["not_covered"],
            *(
                {"node_identity": identity, "reason": "dropped at approval"}
                for identity in record["dropped_nodes"]
            ),
            *(
                {
                    "node_identity": node["node_identity"],
                    "reason": reasons.get(node["node_identity"], default_reason),
                }
                for node in approved
                if node["node_identity"] not in settled
            ),
        ]
        failed = auditor_status != "completed"
        self._store.update_deep_audit_plan(
            deep_audit_id,
            status="failed" if failed else "completed",
            status_reason=f"the auditor run ended {auditor_status}" if failed else None,
            not_covered=not_covered,
        )

    def _skip_reasons(self, audit_run_id: str, approved: list[dict]) -> dict[str, str]:
        """`{node identity: reason}` of the sessions the engine recorded as skipped.

        The item key of a branch ends in its index, and the work list has one item per
        approved node in plan order.
        """
        with self._store.open_read_connection() as conn:
            rows = conn.execute(
                "SELECT item_key, failure_reason FROM node_runs "
                "WHERE run_id = ? AND short_id = ? AND status = 'skipped'",
                (audit_run_id, AUDIT_ITEM_SHORT_ID),
            ).fetchall()
        reasons = {}
        for row in rows:
            index = (row["item_key"] or "").rsplit("/", 1)[-1]
            if index.isdecimal() and int(index) < len(approved) and row["failure_reason"]:
                reasons[approved[int(index)]["node_identity"]] = row["failure_reason"]
        return reasons


def _session_verdicts(
    row: sqlite3.Row, item: dict, catalog: dict[str, ScopeSpec]
) -> list[DeepVerdict]:
    """One verdict per requested and per withheld scope of an auditor session.

    A verdict that is invalid, missing or from a session that did not complete is
    `unauditable` with its reason, and so is a scope the plan withheld from the auditor.
    """
    results: dict = {}
    failure = None
    if row["status"] != "completed":
        failure = (
            f"the auditor session did not complete (status {row['status']}): "
            f"{row['failure_reason'] or 'no reason recorded'}"
        )
    else:
        try:
            results = validate_item_response(extract_verdict_object(row["output"]), item, catalog)
        except InvalidVerdictError as error:
            failure = f"auditor returned an invalid verdict: {error}"
    verdicts = [
        DeepVerdict(entry["scope"], entry["scope_version"], "unauditable", reason=entry["reason"])
        for entry in item["withheld_scopes"]
    ]
    for entry in item["scopes"]:
        scope, version = entry["scope"], entry["scope_version"]
        result = results.get(scope)
        reason = None
        if scope not in catalog:
            reason = uncatalogued_scope_reason(scope)
        elif failure is not None:
            reason = failure
        elif result is None:
            reason = f"the {scope} scope was not answered by the auditor"
        elif isinstance(result, InvalidVerdictError):
            reason = f"auditor returned an invalid verdict: {result}"
        if reason is not None or result is None:
            verdicts.append(DeepVerdict(scope, version, "unauditable", reason=reason))
        else:
            verdicts.append(
                DeepVerdict(
                    scope,
                    version,
                    result.verdict,
                    severity=result.severity,
                    reason=result.reason,
                    origin=result.origin,
                    handbook_rule=result.handbook_rule,
                    proposal=result.proposal,
                )
            )
    return verdicts


def _source_wires(workspace: Path, node: dict) -> list[dict]:
    """The planned sources of a node with the text the auditor reads.

    Raises:
        ValueError: the node's sources changed after the plan was checked.
    """
    current = node_sources(workspace, node["node_identity"], node["definition"])
    if [source.to_plan()["digest"] for source in current] != [
        planned["digest"] for planned in node["sources"]
    ]:
        raise ValueError(f"the sources of {node['node_identity']} changed during the approval")
    return [
        {**planned, "text": source.text}
        for planned, source in zip(node["sources"], current, strict=True)
    ]


def _recorded_item(conn: sqlite3.Connection, row: sqlite3.Row, blob_root: Path) -> dict | None:
    """The deep `item` input the auditor node run recorded, or None when it is unreadable."""
    inputs = resolved_inputs(conn, row, blob_root)
    item = None
    if inputs and "item" in inputs:
        try:
            parsed = json.loads(inputs["item"])
        except ValueError:
            parsed = None
        if (
            isinstance(parsed, dict)
            and {"item_id", "deep_audit_id", "node_identity", "definition_hash", "scopes"}
            <= set(parsed)
            and isinstance(parsed["scopes"], list)
            and isinstance(parsed.get("withheld_scopes"), list)
            and isinstance(parsed.get("executions"), list)
            and parsed["executions"]
        ):
            item = parsed
    return item
