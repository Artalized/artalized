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

"""The pack-dependency report on the wire: at registration and on demand.

Two claims are load-bearing and tested here rather than argued: the report tells
the operator whether the add-on's prerequisites are met in each workspace it is
scoped to, and it changes nothing at all -- no grant, no stored file, no
credential -- while doing so.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import GLOBAL_SCOPE
from artalized_server.manifest import MANIFEST_VERSION
from artalized_server.projects import ProjectRegistry
from artalized_server.public_api import PUBLIC_API_MAJOR
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

ADDON = "branch-atlas"


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token.startswith("good"):
            return VerifiedIdentity(user_sub="user-sub", email="user@example.com")
        raise TokenVerificationError(f"invalid token: {id_token!r}")


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        pass


def _install_pack(workspace: Path, pack: str, capabilities: list[dict]) -> None:
    """Install a pack the way installation does: a manifest and a declaration."""
    pack_root = workspace / ".artalized" / "packs" / pack
    pack_root.mkdir(parents=True, exist_ok=True)
    (pack_root / "manifest.json").write_text(json.dumps({"name": pack}), encoding="utf-8")
    (pack_root / "capabilities.json").write_text(
        json.dumps({"capabilities": capabilities}), encoding="utf-8"
    )


def _branch_graph_declaration() -> dict:
    return {
        "name": "branch-graph",
        "kind": "query",
        "handler": {"type": "script", "path": "scripts/branch-graph.py"},
    }


def _manifest(**overrides) -> dict:
    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "addon": ADDON,
        "name": "Branch Atlas",
        "version": "0.1.0",
        "api_major": PUBLIC_API_MAJOR,
        "capabilities": [{"capability": "read", "scope": GLOBAL_SCOPE}],
        "pack_dependencies": [{"capability": "branch-graph", "kind": "query"}],
    }
    manifest.update(overrides)
    return manifest


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_authenticated(api: WebSocketAPI):
    port = api._server.sockets[0].getsockname()[1]
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert response["type"] == "auth_ok"
    return ws


@pytest.fixture
async def workspace(tmp_path):
    root = tmp_path / "workspace"
    _install_pack(root, "reference", [_branch_graph_declaration()])
    return root


@pytest.fixture
async def api(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    session_store = SessionStore(tmp_path / "sessions.db")
    session_store.open()
    registry = PipelineRegistry(store)
    api = WebSocketAPI(
        registry,
        store,
        PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None),
        ProjectRegistry(store),
        _NoopDeployer(),
        RunMonitorStore(db_path=tmp_path / "state.db"),
        artalized_root=tmp_path,
        verifier=_FakeVerifier(),
        session_store=session_store,
    )
    await api.start(host="127.0.0.1", port=0)
    yield api
    await api.stop()


def _register_project(api: WebSocketAPI, name: str, workspace: Path) -> str:
    return api._project_registry.register(name, str(workspace)).id


class TestTheRegistrationReport:
    async def test_registering_without_a_manifest_reports_nothing(self, api):
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
        assert registered["pack_dependency_report"] is None

    async def test_a_declaring_addon_with_no_grant_evaluates_no_workspace(self, api, workspace):
        _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
        report = registered["pack_dependency_report"]
        # The normal state at registration: the add-on holds no grant yet, so no
        # workspace is in scope. Saying so is the whole point of the field.
        assert report["scopes"] == []
        assert report["workspaces"] == []
        assert report["dependencies"] == [
            {"capability": "branch-graph", "kind": "query", "workspaces": []}
        ]

    async def test_a_scoped_addon_is_told_which_pack_serves_it(self, api, workspace):
        project_id = _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": project_id,
                },
            )
            registered = await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
        assert registered["pack_dependency_report"]["dependencies"] == [
            {
                "capability": "branch-graph",
                "kind": "query",
                "workspaces": [{"project_id": project_id, "served_by": "reference"}],
            }
        ]

    async def test_an_unserved_dependency_does_not_block_the_registration(self, api, workspace):
        project_id = _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": project_id,
                },
            )
            registered = await _send_recv(
                ws,
                {
                    "type": "addon_register",
                    "identity": ADDON,
                    "manifest": _manifest(pack_dependencies=[{"capability": "release-notes"}]),
                },
            )
        assert registered["type"] == "addon_registered"
        assert registered["credential"]
        assert registered["pack_dependency_report"]["dependencies"] == [
            {
                "capability": "release-notes",
                "workspaces": [{"project_id": project_id, "served_by": None}],
            }
        ]

    async def test_producing_the_report_writes_nothing_into_the_workspace(self, api, workspace):
        project_id = _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": project_id,
                },
            )
            before = {
                str(path.relative_to(workspace)): path.read_bytes()
                for path in sorted(workspace.rglob("*"))
                if path.is_file()
            }
            await _send_recv(
                ws,
                {
                    "type": "addon_register",
                    "identity": ADDON,
                    "manifest": _manifest(
                        pack_dependencies=[
                            {"capability": "branch-graph"},
                            {"capability": "release-notes"},
                        ]
                    ),
                },
            )
            after = {
                str(path.relative_to(workspace)): path.read_bytes()
                for path in sorted(workspace.rglob("*"))
                if path.is_file()
            }
        assert after == before

    async def test_declaring_a_dependency_creates_no_grant(self, api, workspace):
        _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
            grants = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
        assert grants["grants"] == []
        # The two vocabularies stay apart in the reply as well as the manifest:
        # `declared` is grant vocabulary and never mentions a pack capability.
        assert grants["declared"] == [{"capability": "read", "scope": GLOBAL_SCOPE}]

    async def test_a_failing_report_still_returns_the_issued_credential(
        self, api, workspace, monkeypatch
    ):
        # The credential plaintext is returned exactly once and issuing it has
        # already rotated the previous one, so an exception raised while
        # building the report must never abort the reply carrying it.
        _register_project(api, "demo", workspace)

        def _explode(*_args, **_kwargs):
            raise OSError("workspace enumeration failed")

        monkeypatch.setattr("artalized_server.api.build_pack_dependency_report", _explode)
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
        assert registered["type"] == "addon_registered"
        assert registered["credential"]
        assert registered["pack_dependency_report"] is None
        # A null report is the published way of saying the manifest declared no
        # `pack_dependencies`. This manifest declared one, so the failure must
        # be named rather than left to read as an absent declaration.
        assert "workspace enumeration failed" in (registered["pack_dependency_report_error"])

    async def test_a_produced_report_names_no_failure(self, api, workspace):
        _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
        assert registered["pack_dependency_report_error"] is None

    async def test_an_undeclared_field_names_no_failure(self, api, workspace):
        # The two reasons a report is absent stay apart from the other side as
        # well: nothing declared is not a failure.
        _register_project(api, "demo", workspace)
        manifest = _manifest()
        del manifest["pack_dependencies"]
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
            )
        assert registered["pack_dependency_report"] is None
        assert registered["pack_dependency_report_error"] is None


class TestTheOnDemandRecheck:
    async def test_it_reflects_a_pack_installed_after_registration(self, api, tmp_path):
        workspace = tmp_path / "late"
        workspace.mkdir()
        project_id = _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": project_id,
                },
            )
            before = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
            _install_pack(workspace, "reference", [_branch_graph_declaration()])
            after = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
        assert before["type"] == "addon_pack_dependencies"
        assert before["pack_dependency_report"]["dependencies"][0]["workspaces"] == [
            {"project_id": project_id, "served_by": None}
        ]
        assert after["pack_dependency_report"]["dependencies"][0]["workspaces"] == [
            {"project_id": project_id, "served_by": "reference"}
        ]

    async def test_it_gains_a_workspace_when_the_scope_widens(self, api, workspace):
        project_id = _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
            before = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": GLOBAL_SCOPE,
                },
            )
            after = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
        assert before["pack_dependency_report"]["workspaces"] == []
        assert [entry["project_id"] for entry in after["pack_dependency_report"]["workspaces"]] == [
            project_id
        ]

    async def test_a_scope_naming_no_project_is_reported(self, api, workspace):
        _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": "p-retired",
                },
            )
            response = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
        report = response["pack_dependency_report"]
        assert report["unresolved_scopes"] == ["p-retired"]
        assert report["workspaces"] == []

    async def test_it_neither_re_registers_nor_rotates_the_credential(self, api, workspace):
        _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
            row_before = api._store.get_addon_identity(ADDON)
            await _send_recv(ws, {"type": "list_addon_pack_dependencies", "identity": ADDON})
            row_after = api._store.get_addon_identity(ADDON)
        assert row_after == row_before
        # The credential issued at registration still authenticates: the check
        # neither minted a replacement nor rotated this one away.
        assert api._store.resolve_addon_credential(registered["credential"]) == ADDON

    async def test_an_unregistered_identity_is_refused(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
        assert response["code"] == "addon_not_registered"

    async def test_it_requires_an_identity(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(ws, {"type": "list_addon_pack_dependencies"})
        assert response["code"] == "missing_field"
        assert response["field"] == "identity"

    async def test_an_addon_without_a_declaration_reports_nothing(self, api, workspace):
        _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {
                    "type": "addon_register",
                    "identity": ADDON,
                    "manifest": {
                        key: value
                        for key, value in _manifest().items()
                        if key != "pack_dependencies"
                    },
                },
            )
            response = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
        assert response["pack_dependency_report"] is None

    async def test_a_failing_report_is_refused_without_dropping_the_connection(
        self, api, workspace, monkeypatch
    ):
        # The dispatcher guards no handler, so an exception escaping this one
        # escapes the read loop: the owner's socket, its subscriptions and its
        # authentication all go with it, and no reply is ever sent.
        _register_project(api, "demo", workspace)

        def _explode(*_args, **_kwargs):
            raise OSError("workspace enumeration failed")

        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
            monkeypatch.setattr("artalized_server.api.build_pack_dependency_report", _explode)
            response = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
            # The operator is told the check failed rather than handed a report
            # -- there is no once-only credential on this reply to protect.
            assert response["type"] == "error"
            assert response["code"] == "pack_dependency_report_failed"
            assert "workspace enumeration failed" in response["message"]
            # The connection survived: it still serves the next request.
            monkeypatch.undo()
            recovered = await _send_recv(
                ws, {"type": "list_addon_pack_dependencies", "identity": ADDON}
            )
        assert recovered["type"] == "addon_pack_dependencies"
        assert recovered["pack_dependency_report"]["dependencies"]


class TestTheStoredManifestIsUnaffected:
    async def test_a_manifest_without_the_field_round_trips_without_one(self, api, workspace):
        _register_project(api, "demo", workspace)
        legacy = {key: value for key, value in _manifest().items() if key != "pack_dependencies"}
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws, {"type": "addon_register", "identity": ADDON, "manifest": legacy}
            )
            listed = await _send_recv(ws, {"type": "list_addons"})
        assert "pack_dependencies" not in registered["manifest"]
        assert "pack_dependencies" not in listed["addons"][0]["manifest"]

    async def test_a_declared_field_round_trips_through_list_addons(self, api, workspace):
        _register_project(api, "demo", workspace)
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "manifest": _manifest()},
            )
            listed = await _send_recv(ws, {"type": "list_addons"})
        assert listed["addons"][0]["manifest"]["pack_dependencies"] == [
            {"capability": "branch-graph", "kind": "query"}
        ]
