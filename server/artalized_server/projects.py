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

import dataclasses
import logging
import os
from collections.abc import Iterable
from pathlib import Path

from .home_project import (
    HOME_PROJECT_NAME,
    HomeProjectImmutableError,
    RefusedWorkspaceError,
    home_workspace_path,
    refused_workspace_reason,
)
from .state import PipelineRecord, PipelineStatus, Project, ProjectCollisionError, utcnow
from .store import SQLiteStateStore

_logger = logging.getLogger(__name__)

STATUS_IDLE = "idle"
STATUS_PIPELINE_RUNNING = "pipeline running"
STATUS_ORPHANED = "orphaned"


class ProjectNotFoundError(KeyError):
    pass


@dataclasses.dataclass(frozen=True)
class ProjectRemoval:
    """The project that was deregistered plus what was cleared with it.

    REQ-UI-076 AC-002: removal reports the outcome rather than a bare success,
    so the client can say what it revoked instead of only that it worked.
    """

    project: Project
    pipeline_ids: tuple[str, ...]
    allowlist_entries: int


class ProjectRegistry:
    """Domain layer over `SQLiteStateStore` for project records.

    Mirrors the `PipelineRegistry` pattern: wraps raw CRUD in domain operations
    and lifts store-level errors into typed exceptions the WebSocket layer can
    pattern-match on. Uniqueness enforcement lives in the store schema
    (`UNIQUE` on `name` and `workspace_path`); this layer simply surfaces the
    resulting `ProjectCollisionError` unchanged.
    """

    def __init__(self, store: SQLiteStateStore, home_directory: Path | None = None) -> None:
        self._store = store
        self._home_directory = home_directory

    @property
    def home_workspace(self) -> str:
        """Canonical workspace path of the home project (the directory may not exist yet)."""
        return home_workspace_path(self._home_directory)

    def is_home_project(self, project: Project) -> bool:
        """Identity of the home project is its workspace path, not its name."""
        return project.workspace_path == self.home_workspace

    def ensure_home_project(self, owner_id: str | None = None) -> Project | None:
        """Register the home project when absent; idempotent and never creates the directory.

        Returns None, after logging a warning, when the name `home` is already
        held by a project at a different path: startup must not crash on it.
        """
        workspace = self.home_workspace
        project = self._store.get_project_by_workspace_path(workspace)
        if project is None and self._store.get_project_by_name(HOME_PROJECT_NAME) is not None:
            _logger.warning(
                "Cannot register the home project: the name %r is held by a project at another path",
                HOME_PROJECT_NAME,
            )
        elif project is None:
            try:
                project = self.register(HOME_PROJECT_NAME, workspace, owner_id=owner_id)
            except ProjectCollisionError:
                _logger.warning("Cannot register the home project: it collided with a project")
        return project

    def ensure_mutable(self, project_id: str, action: str) -> None:
        """Raise `HomeProjectImmutableError` when `project_id` is the home project."""
        if self.is_home_project(self.get(project_id)):
            raise HomeProjectImmutableError(action)

    def register(
        self,
        name: str,
        workspace_path: str,
        owner_id: str | None = None,
        ignore_mode: str = "tracked",
        config_root: str = "",
    ) -> Project:
        reason = refused_workspace_reason(workspace_path, self._home_directory)
        if reason is not None:
            raise RefusedWorkspaceError(workspace_path, reason)
        # bug-010: a symlink, a trailing slash, or a relative path recorded
        # here would silently defeat the string-equality project-scope join
        # `list_runs` and `get_run_with_node_runs` use against `pipelines`,
        # dropping every run with no error. Canonicalize at write time so a
        # project registered from one checkout path and a pipeline
        # registered from another (e.g. two git worktrees of the same repo)
        # still compare equal.
        project = Project.new(
            name=name,
            workspace_path=os.path.realpath(workspace_path),
            owner_id=owner_id,
            ignore_mode=ignore_mode,
            config_root=config_root,
        )
        self._store.save_project(project)
        return project

    def get(self, project_id: str) -> Project:
        project = self._store.get_project(project_id)
        if project is None:
            raise ProjectNotFoundError(project_id)
        return project

    def rename(self, project_id: str, name: str) -> Project:
        """Rename a project, leaving every other field untouched.

        Raises `ProjectNotFoundError` for an unknown `project_id`, or lets a
        `ProjectCollisionError` from `save_project`'s upsert propagate when
        `name` is already held by a different project (`projects.name` is
        `NOT NULL UNIQUE`). `id`, `workspace_path`, `created_at` and
        `owner_id` are carried through unchanged; only `name` and
        `updated_at` change.
        """
        project = self.get(project_id)
        if self.is_home_project(project):
            raise HomeProjectImmutableError("renamed")
        renamed = dataclasses.replace(project, name=name, updated_at=utcnow())
        self._store.save_project(renamed)
        return renamed

    def remove(self, project_id: str) -> ProjectRemoval:
        """Deregister a project, clearing the rows that depend on it.

        Deregistration only: the workspace directory and its contents on disk
        are never touched (REQ-UI-076 AC-003), and run history is left in
        place (only the generated packs those runs pinned are released). Raises
        `ProjectNotFoundError` for an unknown `project_id`.
        """
        project = self.get(project_id)
        if self.is_home_project(project):
            raise HomeProjectImmutableError("removed")
        removal = self._store.delete_project(project_id)
        if removal is None:
            # Lost a race with a concurrent removal between the read above and
            # the delete; the caller's contract is the same either way.
            raise ProjectNotFoundError(project_id)
        return ProjectRemoval(
            project=project,
            pipeline_ids=removal.pipeline_ids,
            allowlist_entries=removal.allowlist_entries,
        )

    def get_by_name(self, name: str) -> Project | None:
        return self._store.get_project_by_name(name)

    def get_by_workspace_path(self, workspace_path: str) -> Project | None:
        return self._store.get_project_by_workspace_path(workspace_path)

    def list(self) -> list[Project]:
        return self._store.list_projects()


def derive_status(
    project: Project,
    pipelines: Iterable[PipelineRecord],
    home_workspace: str | None = None,
) -> str:
    """Compute a project's activity status at query time.

    Precedence (top wins):
      1. `orphaned` — the project's `workspace_path` no longer exists on disk,
         except for the home project (`home_workspace`), whose directory is
         created lazily on first use and so is `idle` until then
      2. `pipeline running` — at least one running pipeline matches the path
      3. `idle` — otherwise

    Returns the enum string that the WebSocket API surfaces to clients. No
    status is stored on the project row; callers invoke this every time.
    """
    if not Path(project.workspace_path).exists() and project.workspace_path != home_workspace:
        return STATUS_ORPHANED
    for pipeline in pipelines:
        if (
            pipeline.status == PipelineStatus.RUNNING
            and pipeline.workspace_path == project.workspace_path
        ):
            return STATUS_PIPELINE_RUNNING
    return STATUS_IDLE


# Re-export so callers only need to import from this module.
__all__ = [
    "ProjectRegistry",
    "ProjectNotFoundError",
    "ProjectRemoval",
    "ProjectCollisionError",
    "RefusedWorkspaceError",
    "HomeProjectImmutableError",
    "HOME_PROJECT_NAME",
    "derive_status",
    "STATUS_IDLE",
    "STATUS_PIPELINE_RUNNING",
    "STATUS_ORPHANED",
]
