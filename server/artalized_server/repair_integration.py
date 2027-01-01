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

"""Start the watchdog integration pipeline for a proven repair (REQ-PIPELINE-123).

A pipeline whose `watchdog:` block names an `integration` pipeline marks the node run it
recovered with a proven repair by recording `repair_finding` in that node run's
`output_detail` (the engine's half). This module is the server's half, ADR 0008 flow step 4:
once the recovering run has ended, it starts the named integration pipeline as a run of its
own, passing it only `finding_path`.

A proven audit patch has no recovered node run (REQ-PIPELINE-109). Its finding comes in through
`RepairIntegrationService.offer` and then takes the same path.

The decision to start is the operator's: `watchdog_integration` in `.artalized/server.json`
is off by default, because the production integration merges without a pull request and
needs branch protection that admits its identity. With the setting off the finding is still
claimed and the node run reports that the integration was not started and why.

At-most-once per finding is enforced by a UNIQUE finding path claimed before the run is
activated. It survives a re-delivered terminal notification, a server restart and a retried
attempt chain. A duplicate merge is the worse failure, so a crash between the claim and the
activation is settled as not started rather than started again.

Nothing here touches the recovering run: it works only after that run's terminal transition,
and an error is logged, never raised.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.concurrency_key import ConcurrencyKeyHeld
from artalized_pipeline.generated_pack_refusal import generated_pack_refusal
from artalized_pipeline.generated_packs import generated_pack_store
from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields

from .registry import PipelineNotFoundError, PipelineRegistry
from .run_monitor import WATCHDOG_INTEGRATION_TRIGGER_SOURCE, RunMonitorStore
from .run_start_gate import RunStartGate, UpgradeInProgressError

_logger = logging.getLogger(__name__)

FINDING_INPUT = "finding_path"
STATUS_STARTED = "started"
STATUS_NOT_STARTED = "not_started"

REASON_SETTING_OFF = (
    "watchdog_integration is off in the server settings (operator opt-in, off by default)"
)
REASON_FINDING_MISSING = "the repair finding is no longer on disk"
REASON_NOT_REGISTERED = "the integration pipeline {reference} is not registered in this workspace"
REASON_CAP_DROPPED = "the integration run was dropped by the concurrency cap"
REASON_INTERRUPTED = "the server stopped before the integration run was started"

_PIPELINE_SUFFIXES = (".yaml", ".yml")

#: Called with `(run_id, node_run_id, integration)` after a finding's outcome is recorded, so a
#: connected client can refresh the node run's `integration` object (the row is decided after
#: the run ended, which no run-state change announces).
IntegrationChangedCallback = Callable[[str, str, dict], Awaitable[None]]


@dataclass(frozen=True)
class RepairFinding:
    """One proven repair: read from a completed node run's `output_detail`, or offered.

    `binding_profile` is the profile to integrate under; None takes the one stored on the run.
    """

    run_id: str
    node_run_id: str
    finding_path: str
    integration_pipeline: str
    binding_profile: str | None = None


@dataclass(frozen=True)
class IntegrationRequest:
    """What the launcher needs to start one integration run."""

    reference: str
    workspace_path: str
    pipeline_id: str
    pipeline_config: str
    finding_path: str
    binding_profile: str | None = None


#: Starts the run and returns its id, or None when the concurrency cap dropped it.
IntegrationLauncher = Callable[[IntegrationRequest], Awaitable[str | None]]


class RepairIntegrationService:
    """Starts the integration pipeline of each proven repair finding once its run has ended.

    `on_run_terminal` and `offer` are the entry points and return at once; the work runs as a task.
    A `launcher` can be injected (tests do); the default activates the registered
    integration pipeline in the recovering run's workspace.
    """

    def __init__(
        self,
        run_monitor: RunMonitorStore,
        registry: PipelineRegistry,
        runner,
        db_path: Path,
        *,
        enabled: bool,
        launcher: IntegrationLauncher | None = None,
        on_integration_changed: IntegrationChangedCallback | None = None,
        start_gate: RunStartGate,
    ) -> None:
        self._store = run_monitor
        self._registry = registry
        self._runner = runner
        self._db_path = db_path
        self._enabled = enabled
        self._launcher = launcher if launcher is not None else self._launch_integration
        self._on_integration_changed = on_integration_changed
        self._start_gate = start_gate
        self._in_flight: set[str] = set()
        self._tasks: set[asyncio.Task] = set()

    # -- entry points --------------------------------------------------

    def on_run_terminal(self, run_id: str) -> None:
        """Offer the findings of a run that just reached a terminal state to the integration."""
        if run_id in self._in_flight:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self._in_flight.add(run_id)
        self._track(self._guarded_integrate(run_id))

    def offer(self, finding: RepairFinding) -> None:
        """Offer a finding that no node run's `output_detail` names (REQ-PIPELINE-109).

        Returns at once and never raises for the finding: the work runs as a task, and the claim
        makes a repeated offer start nothing.
        """
        self._track(self._guarded_offer(finding))

    async def resume(self) -> None:
        """Settle what a previous server lifetime left behind, then re-offer unclaimed findings."""
        for row in await asyncio.to_thread(self._store.list_unfinished_repair_integrations):
            await asyncio.to_thread(self._settle_interrupted, row["finding_path"])
        for run_id in await asyncio.to_thread(self._store.list_run_ids_with_repair_findings):
            self.on_run_terminal(run_id)

    async def wait_idle(self) -> None:
        """Wait until every started task has finished (tests and orderly shutdown)."""
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    def _track(self, work: Coroutine) -> None:
        task = asyncio.get_running_loop().create_task(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # -- lifecycle -----------------------------------------------------

    async def _guarded_offer(self, finding: RepairFinding) -> None:
        try:
            await self._integrate(finding)
        except Exception:  # noqa: BLE001 - an integration failure never reaches the offering side
            _logger.exception("Integration of the finding %s failed", finding.finding_path)

    async def _guarded_integrate(self, run_id: str) -> None:
        try:
            findings = await asyncio.to_thread(self._collect_findings, run_id)
            for finding in findings:
                await self._integrate(finding)
        except Exception:  # noqa: BLE001 - an integration failure never reaches the run
            _logger.exception("Watchdog integration for run %s failed", run_id)
        finally:
            self._in_flight.discard(run_id)

    def _collect_findings(self, run_id: str) -> list[RepairFinding]:
        """Every proven repair of the run's attempt chain.

        A server retry creates a new run row and only the last attempt is announced, so the
        chain is the run and its `parent_run_id` ancestors. A sub-run's node runs share their
        invoking run's id and are included.
        """
        chain = self._attempt_chain(run_id)
        findings: list[RepairFinding] = []
        blob_root = blob_root_for(self._db_path)
        with self._store.open_read_connection() as conn:
            for chain_run_id in chain:
                rows = conn.execute(
                    "SELECT id, run_id, output_detail FROM node_runs "
                    "WHERE run_id = ? AND status = 'completed' AND output_detail IS NOT NULL "
                    "ORDER BY start_timestamp, rowid",
                    (chain_run_id,),
                ).fetchall()
                for row in rows:
                    finding = _finding_of(blob_root, dict(row))
                    if finding is not None:
                        findings.append(finding)
        return findings

    def _attempt_chain(self, run_id: str) -> list[str]:
        chain: list[str] = []
        current: str | None = run_id
        while current is not None and current not in chain:
            chain.append(current)
            run = self._store.get_run_raw(current)
            current = run["parent_run_id"] if run is not None else None
        return chain

    async def _integrate(self, finding: RepairFinding) -> None:
        await self._start_gate.start_when_open(lambda: self._claim_and_start(finding))

    async def _claim_and_start(self, finding: RepairFinding) -> None:
        claimed = await asyncio.to_thread(
            self._store.claim_repair_integration,
            finding_path=finding.finding_path,
            source_run_id=finding.run_id,
            source_node_run_id=finding.node_run_id,
            integration_pipeline=finding.integration_pipeline,
        )
        if not claimed:
            return
        try:
            status, reason, integration_run_id = await self._decide_and_start(finding)
        except UpgradeInProgressError:
            # Unclaimed again: when the upgrade ends this server, the next one offers the finding.
            await asyncio.to_thread(self._store.release_repair_integration, finding.finding_path)
            raise
        except Exception as error:  # noqa: BLE001 - settle the claim, then keep the run untouched
            _logger.exception("Starting the integration for %s failed", finding.finding_path)
            status, reason, integration_run_id = (
                STATUS_NOT_STARTED,
                f"starting the integration failed: {error}",
                None,
            )
        await asyncio.to_thread(
            self._store.mark_repair_integration,
            finding.finding_path,
            status,
            reason,
            integration_run_id,
        )
        await self._announce(finding)

    async def _decide_and_start(self, finding: RepairFinding) -> tuple[str, str | None, str | None]:
        if not self._enabled:
            return STATUS_NOT_STARTED, REASON_SETTING_OFF, None
        if not await asyncio.to_thread(Path(finding.finding_path).is_file):
            return STATUS_NOT_STARTED, REASON_FINDING_MISSING, None
        generated_reason = await self._generated_target_reason(finding)
        if generated_reason is not None:
            return STATUS_NOT_STARTED, generated_reason, None
        request = await self._request_for(finding)
        if request is None:
            reason = REASON_NOT_REGISTERED.format(reference=finding.integration_pipeline)
            return STATUS_NOT_STARTED, reason, None
        integration_run_id = await self._launcher(request)
        if integration_run_id is None:
            return STATUS_NOT_STARTED, REASON_CAP_DROPPED, None
        return STATUS_STARTED, None, integration_run_id

    async def _generated_target_reason(self, finding: RepairFinding) -> str | None:
        """Why the finding is not integrated when its target lies in a generated pack, else None."""
        run = await asyncio.to_thread(self._store.get_run_raw, finding.run_id)
        if run is None:
            return None
        try:
            record = await asyncio.to_thread(self._registry.get, run["pipeline_id"])
        except PipelineNotFoundError:
            return None

        def read_refusal() -> str | None:
            text = Path(finding.finding_path).read_text(encoding="utf-8", errors="replace")
            return generated_store_refusal(Path(record.workspace_path), text)

        return await asyncio.to_thread(read_refusal)

    async def _request_for(self, finding: RepairFinding) -> IntegrationRequest | None:
        run = await asyncio.to_thread(self._store.get_run_raw, finding.run_id)
        if run is None:
            return None
        try:
            recovered_record = await asyncio.to_thread(self._registry.get, run["pipeline_id"])
        except PipelineNotFoundError:
            return None
        configs = {
            f"{_pack_of(finding.integration_pipeline)}:pipelines/"
            f"{_id_of(finding.integration_pipeline)}{suffix}"
            for suffix in _PIPELINE_SUFFIXES
        }
        records = await asyncio.to_thread(
            self._registry.list_by_workspace, recovered_record.workspace_path
        )
        for record in records:
            if record.pipeline_config in configs and not record.retired and not record.quarantined:
                return IntegrationRequest(
                    reference=finding.integration_pipeline,
                    workspace_path=record.workspace_path,
                    pipeline_id=record.id,
                    pipeline_config=record.pipeline_config,
                    finding_path=finding.finding_path,
                    binding_profile=finding.binding_profile or run.get("binding_profile"),
                )
        return None

    async def _launch_integration(self, request: IntegrationRequest) -> str | None:
        """Activate the integration pipeline and run it, never retrying.

        The run starts on the recovering run's stored profile, the one startup validation checked
        the integration pipeline under (REQ-BUG-030); a NULL stored profile (a row created before
        that change) is passed as none and resolves like a fresh launch.

        `max_retries=0` so a transient failure of the integration run is reported as that run's
        failure and never produces a second integration run row for the same finding.
        """
        try:
            run_id = await asyncio.to_thread(
                self._store.activate_for_trigger,
                pipeline_id=request.pipeline_id,
                workspace_path=request.workspace_path,
                pipeline_config=request.pipeline_config,
                trigger_source=WATCHDOG_INTEGRATION_TRIGGER_SOURCE,
                inputs={FINDING_INPUT: request.finding_path},
                binding_profile=request.binding_profile,
                max_retries=0,
            )
        except ConcurrencyKeyHeld:
            run_id = None
        if run_id is not None:
            self._track(
                self._runner.run(
                    request.pipeline_id,
                    run_id=run_id,
                    binding_profile=request.binding_profile,
                    max_retries=0,
                )
            )
        return run_id

    def _settle_interrupted(self, finding_path: str) -> None:
        """Settle a claim left `starting`: adopt the run it activated, else record it unstarted."""
        adopted = self._store.find_integration_run_for_finding(finding_path)
        if adopted is not None:
            self._store.mark_repair_integration(finding_path, STATUS_STARTED, None, adopted)
        else:
            self._store.mark_repair_integration(
                finding_path, STATUS_NOT_STARTED, REASON_INTERRUPTED, None
            )

    async def _announce(self, finding: RepairFinding) -> None:
        if self._on_integration_changed is None:
            return
        integration = await asyncio.to_thread(
            self._store.get_repair_integration, finding.finding_path
        )
        if integration is None:
            return
        try:
            await self._on_integration_changed(finding.run_id, finding.node_run_id, integration)
        except Exception:  # noqa: BLE001 - a push failure is never the integration's failure
            _logger.exception("Announcing the integration of %s failed", finding.finding_path)


def _strings_of(value: object) -> list[str]:
    """Every string anywhere inside a decoded JSON value."""
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [text for child in value.values() for text in _strings_of(child)]
    if isinstance(value, list):
        return [text for child in value for text in _strings_of(child)]
    return []


def generated_store_refusal(workspace_root: Path, finding_text: str) -> str | None:
    """The reason a repair finding must not be integrated because it targets a generated pack.

    A repair whose target file lies in the generated store has no permanent home there: the
    next generation overwrites it. The finding names its target files as paths, so any path
    that lies inside the workspace's generated store refuses the integration, pointing at the
    generator input instead (REQ-PLATFORM-077).
    """
    try:
        document = json.loads(finding_text)
    except ValueError:
        return None
    store = generated_pack_store(workspace_root)
    for text in _strings_of(document):
        try:
            relative = Path(text).resolve().relative_to(store.resolve())
        except (OSError, ValueError):
            continue
        if relative.parts:
            return generated_pack_refusal(
                workspace_root, relative.parts[0], "backport a repair into the generated store"
            )
    return None


def _pack_of(reference: str) -> str:
    return reference.split(":", 1)[0]


def _id_of(reference: str) -> str:
    return reference.split(":", 1)[1]


def _finding_of(blob_root: Path, node_run: dict) -> RepairFinding | None:
    """The proven repair a node run's `output_detail` records, or None."""
    resolve_blob_fields(blob_root, node_run, ("output_detail",))
    try:
        detail = json.loads(node_run["output_detail"] or "")
    except (TypeError, ValueError):
        return None
    marker = detail.get("repair_finding") if isinstance(detail, dict) else None
    if not isinstance(marker, dict):
        return None
    path = marker.get("path")
    pipeline = marker.get("integration_pipeline")
    if (
        not isinstance(path, str)
        or not path
        or not isinstance(pipeline, str)
        or ":" not in pipeline
    ):
        return None
    return RepairFinding(
        run_id=node_run["run_id"],
        node_run_id=node_run["id"],
        finding_path=path,
        integration_pipeline=pipeline,
    )
