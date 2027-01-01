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

"""Resolve an add-on's declared pack dependencies against the packs installed.

An add-on and the pack serving it are two halves of one product, and a manifest
that declares a ``pack_dependencies`` entry is stating a prerequisite: some
installed pack in the workspaces it is scoped to must serve that capability, or
its very first ``pack.query`` fails. This module answers that question and only
that question.

It is deliberately a *report*, never a decision:

- Nothing here consults, creates or widens a grant. The grant scopes are read
  as the definition of "which workspaces", and that is the whole of their role.
- Nothing here writes. Resolution reads each scoped workspace's deployed
  packs, and an unserved dependency is an observation, not a failure -- a
  registration whose report names nothing served still admits the identity.

Scope resolution follows the grants an identity holds, because add-ons carry no
separate workspace list: the global-scope sentinel expands to every registered
project, a project-scoped grant names one, and a scope naming a project that is
not registered is reported as unresolved rather than dropped. An identity that
holds no grants at all therefore evaluates zero workspaces -- reported
explicitly, since it is the normal state immediately after registration.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from .capabilities import GLOBAL_SCOPE
from .manifest import PackDependency
from .pack_capabilities import (
    CapabilityDeclarationError,
    PackCapability,
    find_pack_capability,
    load_pack_capabilities,
)
from .packs import list_resolvable_packs
from .state import Project


@dataclass(frozen=True)
class ResolvedWorkspace:
    """One workspace a dependency report is evaluated against."""

    project_id: str
    project_name: str
    workspace_path: str

    def as_wire(self) -> dict:
        return {
            "project_id": self.project_id,
            "project_name": self.project_name,
            "workspace_path": self.workspace_path,
        }


def resolve_scoped_workspaces(
    scopes: Sequence[str], projects: Sequence[Project]
) -> tuple[list[ResolvedWorkspace], list[str]]:
    """Expand grant *scopes* into the workspaces they name.

    Returns the resolved workspaces (deduplicated, ordered by project id) next
    to the scopes that resolved to no workspace at all. The unresolved list is
    returned rather than discarded: a grant on a project that no longer exists
    is exactly the state an operator needs told about.
    """
    by_id = {project.id: project for project in projects}
    resolved: dict[str, ResolvedWorkspace] = {}
    unresolved: list[str] = []
    for scope in scopes:
        if scope == GLOBAL_SCOPE:
            matched = list(projects)
        else:
            project = by_id.get(scope)
            matched = [project] if project is not None else []
        if not matched:
            if scope not in unresolved:
                unresolved.append(scope)
            continue
        for project in matched:
            resolved[project.id] = ResolvedWorkspace(
                project_id=project.id,
                project_name=project.name,
                workspace_path=project.workspace_path,
            )
    ordered = [resolved[project_id] for project_id in sorted(resolved)]
    return ordered, sorted(unresolved)


def _installed_declarations(workspace_path: str) -> list[tuple[str, list[PackCapability]]]:
    """Read every resolvable pack's declarations in *workspace_path*, in pack order.

    Resolvable, not installed: a first-party pack is never installed and still
    serves the capabilities it declares (REQ-PLATFORM-031).

    Read once per workspace rather than once per (dependency, workspace) pair:
    the declarations are invariant across the dependencies resolved against
    them, and the global scope sentinel expands to every registered project.

    Nothing here raises. A pack whose declarations are malformed is skipped --
    a broken third-party pack must not make an unrelated add-on's report
    unavailable -- and a workspace whose packs cannot be enumerated at all
    (permissions, a dangling mount) reads as no packs installed rather than
    propagating an ``OSError`` into the caller's reply.
    """
    workspace_root = Path(workspace_path)
    try:
        installed = list_resolvable_packs(workspace_root)
    except OSError:
        return []
    declarations: list[tuple[str, list[PackCapability]]] = []
    for pack in installed:
        pack_name = pack["name"]
        try:
            declared = load_pack_capabilities(workspace_root, pack_name)
        except (CapabilityDeclarationError, OSError):
            continue
        declarations.append((pack_name, declared))
    return declarations


def _serving_pack(
    declarations: Sequence[tuple[str, list[PackCapability]]], dependency: PackDependency
) -> str | None:
    """Name the pack among *declarations* serving *dependency*, or None when none does.

    Packs are consulted in installed order and the first match wins.
    """
    for pack_name, declared in declarations:
        capability = find_pack_capability(declared, dependency.capability)
        if capability is None:
            continue
        if dependency.kind is not None and capability.kind is not dependency.kind:
            continue
        return pack_name
    return None


def build_pack_dependency_report(
    dependencies: Sequence[PackDependency] | None,
    scopes: Sequence[str],
    projects: Sequence[Project],
) -> dict | None:
    """Resolve every declared dependency against every scoped workspace.

    Returns ``None`` when the add-on declared no ``pack_dependencies`` field at
    all -- there is nothing to report on, and an empty report would read as a
    satisfied one. A declared-but-empty array yields a report with no entries.
    """
    if dependencies is None:
        return None
    workspaces, unresolved_scopes = resolve_scoped_workspaces(scopes, projects)
    # Nothing to resolve means nothing to read: an empty array still reports its
    # scopes and workspaces, but must not walk every scoped workspace's pack
    # tree -- a manifest and a declaration read per installed pack, on the pack
    # executor while the caller waits -- to produce no entries at all.
    declarations_by_workspace: dict[str, list[tuple[str, list[PackCapability]]]] = {}
    if dependencies:
        for workspace in workspaces:
            if workspace.workspace_path not in declarations_by_workspace:
                declarations_by_workspace[workspace.workspace_path] = _installed_declarations(
                    workspace.workspace_path
                )
    entries = []
    for dependency in dependencies:
        entry = dependency.as_wire()
        entry["workspaces"] = [
            {
                "project_id": workspace.project_id,
                "served_by": _serving_pack(
                    declarations_by_workspace[workspace.workspace_path], dependency
                ),
            }
            for workspace in workspaces
        ]
        entries.append(entry)
    return {
        "scopes": sorted(set(scopes)),
        "workspaces": [workspace.as_wire() for workspace in workspaces],
        "unresolved_scopes": unresolved_scopes,
        "dependencies": entries,
    }
