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

from __future__ import annotations

import builtins
import os

from .state import PipelineRecord, PipelineStatus, utcnow
from .store import SQLiteStateStore


class PipelineNotFoundError(KeyError):
    pass


class PipelineRegistry:
    def __init__(self, store: SQLiteStateStore) -> None:
        self._store = store

    def register(
        self,
        workspace_path: str,
        pipeline_config: str,
        max_retries: int = 3,
        *,
        registrant_subject: str | None = None,
        registrant_email: str | None = None,
        registrant_via_localhost: bool = False,
        pack: str | None = None,
    ) -> PipelineRecord:
        # bug-010: canonicalize the same way ProjectRegistry.register does,
        # so the project-scope join in RunMonitor.list_runs (string equality
        # on workspace_path) is not defeated by a symlink, a trailing slash,
        # or a relative path -- e.g. two git worktrees of the same repo.
        record = PipelineRecord.new(
            os.path.realpath(workspace_path),
            pipeline_config,
            max_retries,
            registrant_subject=registrant_subject,
            registrant_email=registrant_email,
            registrant_via_localhost=registrant_via_localhost,
            pack=pack,
        )
        self._store.save_pipeline(record)
        return record

    def get(self, pipeline_id: str) -> PipelineRecord:
        record = self._store.get_pipeline(pipeline_id)
        if not record:
            raise PipelineNotFoundError(pipeline_id)
        return record

    def list(self) -> list[PipelineRecord]:
        return self._store.list_pipelines()

    def list_by_workspace(self, workspace_path: str) -> builtins.list[PipelineRecord]:
        return self._store.list_pipelines_by_workspace(workspace_path)

    def list_by_config_prefix(
        self, workspace_path: str, config_prefix: str
    ) -> builtins.list[PipelineRecord]:
        """List the registrations whose config path sits under *config_prefix*.

        Retired registrations are included so a caller reconciling that prefix
        sees the full history of what it once owned.
        """
        return self._store.list_pipelines_by_config_prefix(workspace_path, config_prefix)

    def set_retired(
        self, pipeline_id: str, retired: bool, message: str | None = None
    ) -> PipelineRecord:
        """Hide (or restore) a registration without destroying it.

        Retiring is the counterpart of registration for pack reconciliation: the
        pipeline leaves the observable list, but its record -- and everything
        keyed to its id -- survives, so restoring it later returns the same
        identity rather than minting a new one. ``message`` is the reason and replacement a
        retired registration reports; restoring a registration clears it.
        """
        record = self.get(pipeline_id)
        record.retired = retired
        record.retired_message = message if retired else None
        record.updated_at = utcnow()
        self._store.save_pipeline(record)
        return record

    def set_quarantined(self, pipeline_id: str, quarantined: bool) -> PipelineRecord:
        """Flag (or clear) a pipeline's quarantine state (REQ-SERVER-027 AC-007).

        A quarantined pipeline is retained in the store and refused execution;
        clearing the flag re-enables it once its registrant satisfies the active
        policy again.
        """
        record = self.get(pipeline_id)
        record.quarantined = quarantined
        record.updated_at = utcnow()
        self._store.save_pipeline(record)
        return record

    def set_running(self, pipeline_id: str, pid: int) -> PipelineRecord:
        record = self.get(pipeline_id)
        record.status = PipelineStatus.RUNNING
        record.pid = pid
        record.updated_at = utcnow()
        self._store.save_pipeline(record)
        return record

    def set_completed(self, pipeline_id: str) -> PipelineRecord:
        record = self.get(pipeline_id)
        record.status = PipelineStatus.COMPLETED
        record.pid = None
        record.updated_at = utcnow()
        self._store.save_pipeline(record)
        return record

    def set_failed(self, pipeline_id: str, error: str) -> PipelineRecord:
        record = self.get(pipeline_id)
        record.status = PipelineStatus.FAILED
        record.pid = None
        record.last_error = error
        record.updated_at = utcnow()
        self._store.save_pipeline(record)
        return record

    def increment_retry(self, pipeline_id: str, error: str) -> PipelineRecord:
        record = self.get(pipeline_id)
        record.status = PipelineStatus.RETRYING
        record.retry_count += 1
        record.last_error = error
        record.pid = None
        record.updated_at = utcnow()
        self._store.save_pipeline(record)
        return record
