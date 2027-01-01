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

"""Resolving declared pack dependencies against really-installed packs.

The workspaces here are real directories carrying real deployed pack namespaces,
because the question the resolver answers -- does an installed pack serve this
capability -- is a filesystem question. A pack is "installed" by writing the same
two files installation writes: its manifest and its capability declarations.
"""

import json
from pathlib import Path

from artalized_server import pack_dependencies
from artalized_server.manifest import PackDependency
from artalized_server.pack_capabilities import CapabilityKind
from artalized_server.pack_dependencies import (
    build_pack_dependency_report,
    resolve_scoped_workspaces,
)
from artalized_server.state import Project

GLOBAL_SCOPE = "*"


def _install_pack(workspace: Path, pack: str, capabilities: list[dict]) -> None:
    pack_root = workspace / ".artalized" / "packs" / pack
    pack_root.mkdir(parents=True, exist_ok=True)
    (pack_root / "manifest.json").write_text(json.dumps({"name": pack}), encoding="utf-8")
    (pack_root / "capabilities.json").write_text(
        json.dumps({"capabilities": capabilities}), encoding="utf-8"
    )


def _branch_graph_declaration(name: str = "branch-graph", kind: str = "query") -> dict:
    declaration = {
        "name": name,
        "kind": kind,
        "handler": {"type": "script", "path": "scripts/branch-graph.py"},
    }
    if kind == "subscribe":
        declaration["watch"] = {"type": "git.refs"}
    return declaration


def _project(project_id: str, workspace: Path, name: str | None = None) -> Project:
    return Project(
        id=project_id,
        name=name or project_id,
        workspace_path=str(workspace),
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-01T00:00:00Z",
    )


class TestScopeResolution:
    def test_the_global_scope_expands_to_every_registered_project(self, tmp_path):
        projects = [
            _project("p-1", tmp_path / "one"),
            _project("p-2", tmp_path / "two"),
        ]
        workspaces, unresolved = resolve_scoped_workspaces([GLOBAL_SCOPE], projects)
        assert [workspace.project_id for workspace in workspaces] == ["p-1", "p-2"]
        assert unresolved == []

    def test_a_project_scope_names_exactly_one_workspace(self, tmp_path):
        projects = [
            _project("p-1", tmp_path / "one"),
            _project("p-2", tmp_path / "two"),
        ]
        workspaces, unresolved = resolve_scoped_workspaces(["p-2"], projects)
        assert [workspace.project_id for workspace in workspaces] == ["p-2"]
        assert unresolved == []

    def test_overlapping_scopes_evaluate_a_workspace_once(self, tmp_path):
        projects = [_project("p-1", tmp_path / "one")]
        workspaces, _ = resolve_scoped_workspaces([GLOBAL_SCOPE, "p-1"], projects)
        assert [workspace.project_id for workspace in workspaces] == ["p-1"]

    def test_a_scope_naming_no_project_is_reported_not_dropped(self, tmp_path):
        projects = [_project("p-1", tmp_path / "one")]
        workspaces, unresolved = resolve_scoped_workspaces(["p-retired"], projects)
        assert workspaces == []
        assert unresolved == ["p-retired"]

    def test_the_global_scope_over_no_projects_resolves_to_nothing(self):
        workspaces, unresolved = resolve_scoped_workspaces([GLOBAL_SCOPE], [])
        assert workspaces == []
        assert unresolved == [GLOBAL_SCOPE]

    def test_holding_no_grant_evaluates_no_workspace(self, tmp_path):
        workspaces, unresolved = resolve_scoped_workspaces([], [_project("p-1", tmp_path / "one")])
        assert workspaces == []
        assert unresolved == []


class TestDependencyResolution:
    def test_an_installed_pack_serving_the_capability_is_named(self, tmp_path):
        workspace = tmp_path / "one"
        _install_pack(workspace, "reference", [_branch_graph_declaration()])
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph", kind=CapabilityKind.QUERY)],
            [GLOBAL_SCOPE],
            [_project("p-1", workspace, name="demo")],
        )
        assert report["dependencies"] == [
            {
                "capability": "branch-graph",
                "kind": "query",
                "workspaces": [{"project_id": "p-1", "served_by": "reference"}],
            }
        ]
        assert report["workspaces"] == [
            {
                "project_id": "p-1",
                "project_name": "demo",
                "workspace_path": str(workspace),
            }
        ]

    def test_an_unserved_capability_reports_no_serving_pack(self, tmp_path):
        workspace = tmp_path / "one"
        _install_pack(workspace, "reference", [_branch_graph_declaration()])
        report = build_pack_dependency_report(
            [PackDependency(capability="release-notes")],
            [GLOBAL_SCOPE],
            [_project("p-1", workspace)],
        )
        assert report["dependencies"][0]["workspaces"] == [{"project_id": "p-1", "served_by": None}]
        # An undeclared kind is not invented on the way out.
        assert "kind" not in report["dependencies"][0]

    def test_a_kind_mismatch_is_unserved(self, tmp_path):
        workspace = tmp_path / "one"
        _install_pack(workspace, "reference", [_branch_graph_declaration()])
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph", kind=CapabilityKind.SUBSCRIBE)],
            [GLOBAL_SCOPE],
            [_project("p-1", workspace)],
        )
        assert report["dependencies"][0]["workspaces"] == [{"project_id": "p-1", "served_by": None}]

    def test_an_undeclared_kind_matches_whichever_kind_serves_the_name(self, tmp_path):
        workspace = tmp_path / "one"
        _install_pack(
            workspace,
            "reference",
            [_branch_graph_declaration("branch-graph-live", kind="subscribe")],
        )
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph-live")],
            [GLOBAL_SCOPE],
            [_project("p-1", workspace)],
        )
        assert report["dependencies"][0]["workspaces"] == [
            {"project_id": "p-1", "served_by": "reference"}
        ]

    def test_each_workspace_is_answered_separately(self, tmp_path):
        served = tmp_path / "served"
        bare = tmp_path / "bare"
        _install_pack(served, "reference", [_branch_graph_declaration()])
        bare.mkdir()
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph")],
            [GLOBAL_SCOPE],
            [_project("p-1", served), _project("p-2", bare)],
        )
        assert report["dependencies"][0]["workspaces"] == [
            {"project_id": "p-1", "served_by": "reference"},
            {"project_id": "p-2", "served_by": None},
        ]

    def test_a_pack_with_broken_declarations_is_skipped_not_raised_on(self, tmp_path):
        workspace = tmp_path / "one"
        _install_pack(workspace, "broken", [{"name": "branch-graph"}])
        _install_pack(workspace, "reference", [_branch_graph_declaration()])
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph")],
            [GLOBAL_SCOPE],
            [_project("p-1", workspace)],
        )
        assert report["dependencies"][0]["workspaces"] == [
            {"project_id": "p-1", "served_by": "reference"}
        ]

    def test_an_identity_with_no_grant_reports_zero_workspaces_explicitly(self, tmp_path):
        workspace = tmp_path / "one"
        _install_pack(workspace, "reference", [_branch_graph_declaration()])
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph")],
            [],
            [_project("p-1", workspace)],
        )
        assert report["scopes"] == []
        assert report["workspaces"] == []
        # The dependency is still named -- what is empty is the evaluation, and
        # the report says which.
        assert report["dependencies"][0]["capability"] == "branch-graph"
        assert report["dependencies"][0]["workspaces"] == []

    def test_a_scope_naming_no_project_reaches_the_report(self, tmp_path):
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph")],
            ["p-retired"],
            [_project("p-1", tmp_path / "one")],
        )
        assert report["unresolved_scopes"] == ["p-retired"]

    def test_an_absent_declaration_yields_no_report(self, tmp_path):
        assert build_pack_dependency_report(None, [GLOBAL_SCOPE], []) is None

    def test_a_declared_empty_array_yields_an_empty_report(self, tmp_path):
        report = build_pack_dependency_report([], [GLOBAL_SCOPE], [])
        assert report is not None
        assert report["dependencies"] == []


class TestResolutionIsReadOnly:
    def test_no_file_in_the_workspace_is_created_or_changed(self, tmp_path):
        workspace = tmp_path / "one"
        _install_pack(workspace, "reference", [_branch_graph_declaration()])
        before = {
            path: path.read_bytes() for path in sorted(workspace.rglob("*")) if path.is_file()
        }
        build_pack_dependency_report(
            [
                PackDependency(capability="branch-graph"),
                PackDependency(capability="release-notes"),
            ],
            [GLOBAL_SCOPE],
            [_project("p-1", workspace)],
        )
        after = {path: path.read_bytes() for path in sorted(workspace.rglob("*")) if path.is_file()}
        assert after == before

    def test_a_workspace_that_does_not_exist_is_answered_not_created(self, tmp_path):
        missing = tmp_path / "gone"
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph")],
            [GLOBAL_SCOPE],
            [_project("p-1", missing)],
        )
        assert report["dependencies"][0]["workspaces"] == [{"project_id": "p-1", "served_by": None}]
        assert not missing.exists()


class TestResolutionSurvivesAnUnreadableWorkspace:
    """The report observes; it never propagates a filesystem failure upward.

    A registration reply carries the once-only credential plaintext next to the
    report, so an exception escaping the report builder would destroy the
    registration's primary output.
    """

    def test_an_unenumerable_packs_directory_reads_as_no_pack_installed(
        self, tmp_path, monkeypatch
    ):
        workspace = tmp_path / "one"
        _install_pack(workspace, "reference", [_branch_graph_declaration()])

        def _explode(_root):
            raise OSError("packs directory is unreadable")

        monkeypatch.setattr(pack_dependencies, "list_resolvable_packs", _explode)
        report = build_pack_dependency_report(
            [PackDependency(capability="branch-graph")],
            [GLOBAL_SCOPE],
            [_project("p-1", workspace)],
        )
        assert report["dependencies"][0]["workspaces"] == [{"project_id": "p-1", "served_by": None}]


class TestWorkspaceDeclarationsAreReadOnce:
    def test_every_dependency_resolves_against_one_read_per_workspace(self, tmp_path, monkeypatch):
        # Declarations are invariant across the dependencies resolved against
        # them, and the global scope expands to every registered project, so a
        # per-(dependency, workspace) read scales with the whole registry.
        workspaces = []
        for index in range(3):
            workspace = tmp_path / f"ws-{index}"
            _install_pack(workspace, "reference", [_branch_graph_declaration()])
            workspaces.append(workspace)
        scanned: list[Path] = []
        real_list = pack_dependencies.list_resolvable_packs

        def _counting(root):
            scanned.append(root)
            return real_list(root)

        monkeypatch.setattr(pack_dependencies, "list_resolvable_packs", _counting)
        report = build_pack_dependency_report(
            [
                PackDependency(capability="branch-graph"),
                PackDependency(capability="release-notes"),
                PackDependency(capability="changelog"),
            ],
            [GLOBAL_SCOPE],
            [_project(f"p-{index}", path) for index, path in enumerate(workspaces)],
        )
        assert len(scanned) == len(workspaces)
        assert [entry["served_by"] for entry in report["dependencies"][0]["workspaces"]] == [
            "reference"
        ] * len(workspaces)

    def test_an_empty_declaration_reads_no_workspace_at_all(self, tmp_path, monkeypatch):
        # A declared-but-empty array resolves nothing, so reading every scoped
        # workspace's packs buys nothing -- and the global scope makes "every
        # scoped workspace" the entire project registry.
        workspaces = []
        for index in range(3):
            workspace = tmp_path / f"ws-{index}"
            _install_pack(workspace, "reference", [_branch_graph_declaration()])
            workspaces.append(workspace)
        scanned: list[Path] = []
        real_list = pack_dependencies.list_resolvable_packs

        def _counting(root):
            scanned.append(root)
            return real_list(root)

        monkeypatch.setattr(pack_dependencies, "list_resolvable_packs", _counting)
        projects = [_project(f"p-{index}", path) for index, path in enumerate(workspaces)]
        report = build_pack_dependency_report([], [GLOBAL_SCOPE], projects)
        assert scanned == []
        # The report shape is unchanged: the scopes and the workspaces they
        # resolved to are still reported, there is simply nothing to resolve.
        assert report["dependencies"] == []
        assert [entry["project_id"] for entry in report["workspaces"]] == [
            project.id for project in projects
        ]
        assert report["scopes"] == [GLOBAL_SCOPE]
        assert report["unresolved_scopes"] == []
