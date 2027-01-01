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

"""Capped runs of a first-party pack's pipelines (REQ-PIPELINE-109, REQ-PIPELINE-152).

A paid step the server starts on a person's approval runs as a pipeline run of its own: the work
list goes to it as a file, the approved token cap sits on its run row, where the engine enforces
it before each session, and it is never retried, because one approval pays for one run.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.concurrency_key import ConcurrencyKeyRefusal
from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields

from .pack_resolution import resolve_pack_file
from .registry import PipelineRegistry
from .run_audit import TERMINAL_RUN_STATUSES
from .run_monitor import RunMonitorStore


class PackRunUnavailableError(RuntimeError):
    """The pipeline run could not be started."""


@dataclass(frozen=True)
class PackPipeline:
    """A pack's pipeline and the name of the input that takes the path of its work list."""

    pack: str
    name: str
    work_list_input: str

    @property
    def config(self) -> str:
        return f"{self.pack}:pipelines/{self.name}.yaml"

    def supported_profile(self, workspace: Path, profile: str | None) -> str | None:
        """`profile` when the pack ships a binding of the pipeline for it, else None."""
        supported = None
        if profile and resolve_pack_file(
            workspace, self.pack, "bindings", f"{self.name}.{profile}.binding.yaml"
        ):
            supported = profile
        return supported


def work_list_file(workspace: Path, directory: str, plan_id: str) -> Path:
    """Where the work list of one approved plan is handed to its pipeline.

    A file, not an input value, because of the input ceiling of a script node (REQ-BUG-032): a
    real work list is far larger than a script node's environment allows.
    """
    return workspace / ".artalized" / directory / f"{plan_id}.items.json"


class CappedPackRuns:
    """Starts pack pipelines under a token cap and tells when their runs have ended.

    `track` keeps the task that drives a started run, so its owner can wait for it.
    """

    def __init__(
        self,
        store: RunMonitorStore,
        registry: PipelineRegistry,
        runner,
        track: Callable[[Coroutine], None],
    ) -> None:
        self._store = store
        self._registry = registry
        self._runner = runner
        self._track = track

    async def start(
        self,
        workspace: Path,
        pipeline: PackPipeline,
        work_list: Path,
        items: list[dict],
        cap_tokens: int,
        binding_profile: str | None,
    ) -> str:
        """Write the work list, start the pipeline registered in the workspace, return the run id.

        Raises:
            PackRunUnavailableError: the pipeline is not registered, or its run was refused.
        """
        registered = await asyncio.to_thread(self._registry.list_by_workspace, str(workspace))
        record = next(
            (
                candidate
                for candidate in registered
                if candidate.pipeline_config == pipeline.config
                and not candidate.retired
                and not candidate.quarantined
            ),
            None,
        )
        if record is None:
            raise PackRunUnavailableError(
                f"the {pipeline.pack}/{pipeline.name} pipeline is not registered in this workspace"
            )
        await asyncio.to_thread(_write_work_list, work_list, items)
        profile = pipeline.supported_profile(workspace, binding_profile)
        try:
            run_id = await asyncio.to_thread(
                self._store.activate_for_trigger,
                pipeline_id=record.id,
                workspace_path=record.workspace_path,
                pipeline_config=record.pipeline_config,
                trigger_source="api",
                inputs={pipeline.work_list_input: str(work_list)},
                binding_profile=profile,
                max_retries=0,
                spend_cap_tokens=cap_tokens,
            )
        except ConcurrencyKeyRefusal as refusal:
            raise PackRunUnavailableError(
                f"the {pipeline.name} run was refused: {refusal}"
            ) from refusal
        if run_id is None:
            raise PackRunUnavailableError(
                f"the {pipeline.name} run was dropped by the concurrency cap"
            )
        self._track(
            self._runner.run(record.id, run_id=run_id, binding_profile=profile, max_retries=0)
        )
        return run_id

    async def ended(self, run_id: str) -> bool:
        """Whether the run is terminal and its engine has stopped.

        A cancel ends the run row before the engine stops, and the engine still records the
        partial usage of the sessions it interrupts.
        """
        status = await asyncio.to_thread(self.status, run_id)
        driven = self._runner is not None and self._runner.is_driving(run_id)
        return status in TERMINAL_RUN_STATUSES and not driven

    def branches(self, run_id: str, short_id: str) -> list[dict]:
        """The node runs of one fan-out interior node, oldest first, outputs resolved.

        `index` is the position of the branch's item in the work list; None when it is unknown.
        """
        with self._store.open_read_connection() as conn:
            rows = conn.execute(
                "SELECT id, status, output, item_key, failure_reason FROM node_runs "
                "WHERE run_id = ? AND short_id = ? ORDER BY start_timestamp, rowid",
                (run_id, short_id),
            ).fetchall()
        blob_root = blob_root_for(self._store.db_path)
        branches = []
        for row in rows:
            index = (row["item_key"] or "").rsplit("/", 1)[-1]
            branch = resolve_blob_fields(blob_root, dict(row), ("output",))
            branches.append({**branch, "index": int(index) if index.isdecimal() else None})
        return branches

    def status(self, run_id: str) -> str:
        """The run's status; a run without a row counts as failed."""
        with self._store.open_read_connection() as conn:
            row = conn.execute("SELECT status FROM runs WHERE id = ?", (run_id,)).fetchone()
        return row["status"] if row is not None else "failed"


def _write_work_list(path: Path, items: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(items), encoding="utf-8")
