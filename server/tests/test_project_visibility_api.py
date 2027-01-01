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

"""Server-side coverage for the REQ-SERVER-015 per-project visibility allowlist.

Each test wires a real ``WebSocketAPI`` against a fresh per-test SQLite store and
drives it over a bare ``websockets.connect()`` socket -- the same shape as the
production wire protocol, with no client-side filtering layer of any kind. This
doubles as AC-004 evidence: every assertion here is proof the block (or filter)
happens inside the server, not in some client the test never builds.

Two client identities are simulated purely in-process via `_MultiIdentityVerifier`,
which maps distinct fake auth tokens to distinct emails -- no second machine, no
external service, nothing that leaves this process.

Every raw ``websockets.connect()`` in this module dials ``127.0.0.1``, which the
server sees as a loopback connection and therefore trusts as the workspace owner
by construction (matching the write-path gate's unconditional loopback trust).
Tests that exercise the *allowlist* decision rather than the *owner-bypass*
decision flip the ``_is_localhost_connection`` seam to ``lambda ws: False``
first, the same convention used in ``test_allowlist_api.py`` and
``test_config_audit_api.py``, so the simulated caller is a genuine non-owner
remote client with no ``owner_subject`` configured to match.
"""

import json
from pathlib import Path
from typing import ClassVar

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore
from tests.remote_callers import treat_as_remote_accounts
from tests.state_poll import stop_state_poll

ALICE_EMAIL = "alice@example.com"
BOB_EMAIL = "bob@example.com"


class _MultiIdentityVerifier:
    """Maps distinct fake tokens to distinct identities, simulating two callers."""

    _IDENTITIES: ClassVar[dict[str, VerifiedIdentity]] = {
        "alice": VerifiedIdentity(user_sub="alice-sub", email=ALICE_EMAIL),
        "bob": VerifiedIdentity(user_sub="bob-sub", email=BOB_EMAIL),
    }

    def verify(self, id_token: str) -> VerifiedIdentity:
        try:
            return self._IDENTITIES[id_token]
        except KeyError:
            raise TokenVerificationError(f"invalid token: {id_token!r}") from None


@pytest.fixture
def store(tmp_path):
    s = SQLiteStateStore(db_path=tmp_path / "state.db")
    s.open()
    yield s
    s.close()


@pytest.fixture
def registry(store):
    return PipelineRegistry(store)


@pytest.fixture
def project_registry(store):
    return ProjectRegistry(store)


@pytest.fixture
def runner(registry):
    return PipelineRunner(registry, pipeline_fn=lambda *args, **kwargs: None)


@pytest.fixture
def run_monitor(tmp_path):
    return RunMonitorStore(db_path=tmp_path / "state.db")


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


@pytest.fixture
def session_store(tmp_path):
    s = SessionStore(tmp_path / "sessions.db")
    s.open()
    return s


@pytest.fixture
async def api(registry, store, runner, project_registry, run_monitor, session_store, tmp_path):
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        _NoopDeployer(),
        run_monitor,
        artalized_root=tmp_path,
        verifier=_MultiIdentityVerifier(),
        session_store=session_store,
    )
    await server.start(host="127.0.0.1", port=0)
    yield server
    await server.stop()


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_as(api: WebSocketAPI, token: str):
    """Open a raw WebSocket connection and authenticate as *token*'s identity."""
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    resp = await _send_recv(ws, {"type": "auth", "id_token": token})
    assert resp["type"] == "auth_ok", f"auth failed for {token!r}: {resp}"
    return ws


def _workspace_with_pipeline(workspace: Path) -> str:
    """Create a workspace holding the minimal pipeline file a trigger resolves."""
    workspace.mkdir(parents=True)
    (workspace / "pipeline.yaml").write_text("pipeline:\n  id: p\n  nodes: {}\n")
    return str(workspace)


def _assert_not_authorized(response: dict) -> None:
    assert response["type"] == "error"
    assert response["code"] == "not_authorized"


class TestOpenProjectNoAllowlist:
    """TC-001 / AC-001: a project with zero allowlist rows stays open to all."""

    async def test_open_project_visible_on_all_four_surfaces(
        self, api, store, registry, project_registry, tmp_path
    ):
        workspace = _workspace_with_pipeline(tmp_path / "open")
        project = project_registry.register("Open Project", workspace)
        record = registry.register(workspace, "pipeline.yaml")
        assert store.list_allowlist_entries(project.id) == []

        async with await _connect_as(api, "bob") as ws:
            projects_resp = await _send_recv(ws, {"type": "list_projects"})
            assert project.id in {p["id"] for p in projects_resp["projects"]}

            pipelines_resp = await _send_recv(
                ws, {"type": "list_pipelines", "project_id": project.id}
            )
            assert pipelines_resp["type"] == "pipelines_list"
            assert record.id in {p["id"] for p in pipelines_resp["pipelines"]}

            trigger_resp = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": record.id}
            )
            assert trigger_resp["type"] == "pipeline_triggered"

            subscribe_resp = await _send_recv(
                ws,
                {"type": "runs.subscribe", "scope": "project", "scope_id": project.id},
            )
            assert subscribe_resp["type"] == "runs_subscribed"


class TestRestrictedProjectEnforcement:
    """TC-002 / TC-004 / AC-002 / AC-004: single-target surfaces gate by allowlist."""

    async def test_allowlisted_caller_succeeds_on_targeted_surfaces(
        self, api, store, registry, project_registry, tmp_path
    ):
        await stop_state_poll(api)
        workspace = _workspace_with_pipeline(tmp_path / "restricted-a")
        project = project_registry.register("Restricted", workspace)
        record = registry.register(workspace, "pipeline.yaml")
        store.add_allowlist_entry(project.id, ALICE_EMAIL)

        # Treat the loopback test connection as a remote, non-owner caller so
        # this exercises the allowlist decision itself, not the owner bypass.
        treat_as_remote_accounts(api, ALICE_EMAIL, BOB_EMAIL)
        async with await _connect_as(api, "alice") as ws:
            pipelines_resp = await _send_recv(
                ws, {"type": "list_pipelines", "project_id": project.id}
            )
            assert pipelines_resp["type"] == "pipelines_list"

            trigger_resp = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": record.id}
            )
            assert trigger_resp["type"] == "pipeline_triggered"

            subscribe_resp = await _send_recv(
                ws,
                {"type": "runs.subscribe", "scope": "project", "scope_id": project.id},
            )
            assert subscribe_resp["type"] == "runs_subscribed"

            projects_resp = await _send_recv(ws, {"type": "list_projects"})
            assert project.id in {p["id"] for p in projects_resp["projects"]}

    async def test_non_allowlisted_caller_blocked_on_targeted_surfaces(
        self, api, store, registry, project_registry
    ):
        project = project_registry.register("Restricted", "/ws/restricted-b")
        record = registry.register("/ws/restricted-b", "pipeline.yaml")
        store.add_allowlist_entry(project.id, ALICE_EMAIL)

        # Treat the loopback test connection as a remote, non-owner caller so
        # this exercises the allowlist decision itself, not the owner bypass.
        treat_as_remote_accounts(api, ALICE_EMAIL, BOB_EMAIL)
        async with await _connect_as(api, "bob") as ws:
            pipelines_resp = await _send_recv(
                ws, {"type": "list_pipelines", "project_id": project.id}
            )
            _assert_not_authorized(pipelines_resp)

            trigger_resp = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": record.id}
            )
            _assert_not_authorized(trigger_resp)

            subscribe_resp = await _send_recv(
                ws,
                {"type": "runs.subscribe", "scope": "project", "scope_id": project.id},
            )
            _assert_not_authorized(subscribe_resp)


class TestListProjectsFiltering:
    """TC-002 / TC-005 / AC-002 / AC-005: aggregate-list surfaces filter, not error."""

    async def test_list_projects_filters_restricted_project(self, api, store, project_registry):
        open_project = project_registry.register("Open", "/ws/open-c")
        restricted_project = project_registry.register("Restricted", "/ws/restricted-c")
        store.add_allowlist_entry(restricted_project.id, ALICE_EMAIL)

        # Treat the loopback test connection as a remote, non-owner caller so
        # this exercises the allowlist decision itself, not the owner bypass.
        treat_as_remote_accounts(api, ALICE_EMAIL, BOB_EMAIL)
        async with await _connect_as(api, "bob") as ws:
            resp = await _send_recv(ws, {"type": "list_projects"})
            ids = {p["id"] for p in resp["projects"]}
        assert open_project.id in ids
        assert restricted_project.id not in ids

        async with await _connect_as(api, "alice") as ws:
            resp = await _send_recv(ws, {"type": "list_projects"})
            ids = {p["id"] for p in resp["projects"]}
        assert open_project.id in ids
        assert restricted_project.id in ids

    async def test_list_pipelines_without_project_id_filters_by_project(
        self, api, store, registry, project_registry
    ):
        open_project = project_registry.register("Open", "/ws/open-d")
        restricted_project = project_registry.register("Restricted", "/ws/restricted-d")
        open_pipeline = registry.register(open_project.workspace_path, "open.yaml")
        restricted_pipeline = registry.register(
            restricted_project.workspace_path, "restricted.yaml"
        )
        store.add_allowlist_entry(restricted_project.id, ALICE_EMAIL)

        # Treat the loopback test connection as a remote, non-owner caller so
        # this exercises the allowlist decision itself, not the owner bypass.
        treat_as_remote_accounts(api, ALICE_EMAIL, BOB_EMAIL)
        async with await _connect_as(api, "bob") as ws:
            resp = await _send_recv(ws, {"type": "list_pipelines"})
            ids = {p["id"] for p in resp["pipelines"]}
        assert open_pipeline.id in ids
        assert restricted_pipeline.id not in ids

        async with await _connect_as(api, "alice") as ws:
            resp = await _send_recv(ws, {"type": "list_pipelines"})
            ids = {p["id"] for p in resp["pipelines"]}
        assert open_pipeline.id in ids
        assert restricted_pipeline.id in ids


class TestOwnerBypass:
    """Regression for bug-001: the visibility gate must honor the same
    workspace-owner/loopback-trust bypass as the write-path gate.

    The default single-owner deployment configures no ``owner_subject`` or
    ``owner_email``, so a loopback caller with no id_token gets the AC-001
    offline-owner session, whose ``email`` is ``None`` (``_offline_owner_identity``).
    ``art allowlist add`` never auto-adds the owner's own email, so the very
    first allowlist entry on a project -- for someone else entirely -- must
    not silently lock the owner out of a project it still administers via
    every other authorization gate (writes, admin restart).
    """

    async def test_offline_owner_sees_and_operates_on_project_missing_from_its_own_allowlist(
        self, api, store, registry, project_registry, tmp_path
    ):
        workspace = _workspace_with_pipeline(tmp_path / "owner-bypass")
        project = project_registry.register("Owner Bypass", workspace)
        record = registry.register(workspace, "pipeline.yaml")
        # The project is restricted to someone else's email; the owner is
        # deliberately never added, mirroring `art allowlist add` never
        # auto-adding the owner.
        store.add_allowlist_entry(project.id, BOB_EMAIL)

        ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
        try:
            # No id_token: the connection is loopback and the server runs in
            # the default oauth-personal mode, so this is the AC-001 offline
            # loopback-owner bypass -- the same trusted-local single-user
            # contract the admin CLI relies on, with owner_subject/owner_email
            # left unconfigured.
            auth_resp = await _send_recv(ws, {"type": "auth"})
            assert auth_resp["type"] == "auth_ok", auth_resp

            projects_resp = await _send_recv(ws, {"type": "list_projects"})
            assert project.id in {p["id"] for p in projects_resp["projects"]}

            pipelines_resp = await _send_recv(
                ws, {"type": "list_pipelines", "project_id": project.id}
            )
            assert pipelines_resp["type"] == "pipelines_list"
            assert record.id in {p["id"] for p in pipelines_resp["pipelines"]}

            aggregate_resp = await _send_recv(ws, {"type": "list_pipelines"})
            assert record.id in {p["id"] for p in aggregate_resp["pipelines"]}

            trigger_resp = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": record.id}
            )
            assert trigger_resp["type"] == "pipeline_triggered"

            subscribe_resp = await _send_recv(
                ws,
                {"type": "runs.subscribe", "scope": "project", "scope_id": project.id},
            )
            assert subscribe_resp["type"] == "runs_subscribed"
        finally:
            await ws.close()
