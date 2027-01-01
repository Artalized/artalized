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

"""Poll open Message Batches jobs and resume the runs waiting on them (REQ-PIPELINE-131).

A run whose batch nodes are parked holds no engine worker. This poller, started with the
server, retrieves each open job's status at a fixed interval, records the jobs that ended
and respawns the engine for every waiting run whose jobs have all ended, through the same
path a restart resume takes. A run whose lane is at its cap stays waiting until a slot
frees, is never dropped and never cancels another run (D-10).
"""

import asyncio
import logging
import os
from collections.abc import Callable
from typing import Any

from artalized_pipeline.assistant_backends.messages_api import (
    build_client,
    resolve_messages_api_key,
)
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.run_start_gate import UpgradeInProgressError

_logger = logging.getLogger(__name__)

BATCH_POLL_INTERVAL_SECONDS = 60.0
BATCH_POLL_INTERVAL_ENV_VAR = "ARTALIZED_BATCH_POLL_INTERVAL_SECONDS"


def resolve_poll_interval(configured: float | None = None) -> float:
    """The polling interval: the argument, else the environment variable, else the default."""
    resolved = BATCH_POLL_INTERVAL_SECONDS
    if configured is not None:
        resolved = configured
    else:
        raw = os.environ.get(BATCH_POLL_INTERVAL_ENV_VAR, "").strip()
        try:
            if raw and float(raw) > 0:
                resolved = float(raw)
        except ValueError:
            _logger.warning("ignoring non-numeric %s=%r", BATCH_POLL_INTERVAL_ENV_VAR, raw)
    return resolved


def cancel_open_batch_jobs(run_monitor: RunMonitorStore, run_id: str) -> int:
    """Cancel every open batch job of a run through the batch API, best effort.

    An API error is logged and never stops the cancel. Each job is marked cancelled
    either way, so the poller never retrieves it again. Returns the jobs cancelled.
    """
    jobs = run_monitor.list_open_batch_jobs(run_id)
    if not jobs:
        return 0
    api_key = resolve_messages_api_key()
    client = build_client(api_key) if api_key else None
    for job in jobs:
        if client is None:
            _logger.warning(
                "no Messages API key in the server environment; batch %s of run %s "
                "is marked cancelled without calling the batch API",
                job["batch_id"],
                run_id,
            )
        else:
            try:
                client.messages.batches.cancel(job["batch_id"])
            except Exception:
                _logger.warning(
                    "cancelling batch %s of run %s through the batch API failed",
                    job["batch_id"],
                    run_id,
                    exc_info=True,
                )
        run_monitor.mark_batch_job(job["id"], "cancelled")
    return len(jobs)


class BatchJobPoller:
    """The server task that ends open batch jobs and resumes the runs waiting on them."""

    def __init__(
        self,
        run_monitor: RunMonitorStore,
        runner: Any,
        *,
        control_kwargs: Callable[[dict], dict],
        interval_seconds: float | None = None,
    ) -> None:
        """Hold the stores and the runner the poller drives.

        `control_kwargs` turns a run row into the run-level keyword arguments the runner
        takes (retries, timeout), so the poller needs no knowledge of the API module.
        """
        self.__run_monitor = run_monitor
        self.__runner = runner
        self.__control_kwargs = control_kwargs
        self.__interval_seconds = resolve_poll_interval(interval_seconds)
        self.__loop_task: asyncio.Task | None = None
        self.__resumed_tasks: set[asyncio.Task] = set()

    def start(self) -> None:
        """Start the polling loop on the running event loop."""
        if self.__loop_task is None:
            self.__loop_task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        """Stop the polling loop; the engine tasks it spawned are left to finish."""
        task, self.__loop_task = self.__loop_task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def tick(self) -> None:
        """One poll: record the jobs that ended, then resume the runs that are ready."""
        await self._record_ended_jobs()
        await self._resume_ready_runs()

    async def _loop(self) -> None:
        while True:
            try:
                await self.tick()
            except Exception:
                _logger.exception("batch job poll failed; retrying at the next interval")
            await asyncio.sleep(self.__interval_seconds)

    async def _record_ended_jobs(self) -> None:
        jobs = await asyncio.to_thread(self.__run_monitor.list_open_batch_jobs)
        api_key = resolve_messages_api_key() if jobs else None
        if jobs and api_key is None:
            _logger.warning("open batch jobs but no Messages API key in the server environment")
            return
        for job in jobs:
            try:
                batch = await asyncio.to_thread(self._retrieve, api_key, job["batch_id"])
            except Exception:
                _logger.warning(
                    "status check of batch %s (run %s) failed; retrying at the next interval",
                    job["batch_id"],
                    job["run_id"],
                    exc_info=True,
                )
                continue
            if batch.processing_status == "ended":
                await asyncio.to_thread(self.__run_monitor.mark_batch_job, job["id"], "ended")

    @staticmethod
    def _retrieve(api_key: str | None, batch_id: str) -> Any:
        return build_client(api_key or "").messages.batches.retrieve(batch_id)

    async def _resume_ready_runs(self) -> None:
        ready_runs = await asyncio.to_thread(self.__run_monitor.list_ready_waiting_runs)
        for run in ready_runs:
            if not await asyncio.to_thread(self.__run_monitor.lane_has_free_slot, run["id"]):
                continue
            try:
                resumed = await asyncio.to_thread(self.__run_monitor.resume_waiting_run, run["id"])
            except UpgradeInProgressError:
                return  # The runs stay `waiting`; a later poll resumes them.
            if resumed:
                self._respawn(run)

    def _respawn(self, run: dict) -> None:
        task = asyncio.create_task(
            self.__runner.run(
                run["pipeline_id"],
                run_id=run["id"],
                binding_profile=run.get("binding_profile"),
                **self.__control_kwargs(run),
            )
        )
        self.__resumed_tasks.add(task)
        task.add_done_callback(self.__resumed_tasks.discard)
