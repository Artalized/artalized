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

"""Scope resolution, live classification and egress filtering for add-on access.

Where ``test_addon_api`` covers the capability model end to end, this module
pins the behaviour that made the model bypassable:

- the authorization scope is derived from the handle the *handler* acts on, so
  attaching a granted ``project_id`` to a request against another workspace
  denies rather than admits;
- every documented ``runs.subscribe`` scope resolves, so a project-scope
  subscription is admitted by a grant on that project;
- the add-on classification tracks the registry live, so registering an
  identity confines its already-open session and logout drops it;
- server-pushed events are filtered by live grants, so a zero-grant add-on
  observes nothing and a revocation stops an established stream.

Each test drives a real WebSocket connection against a fresh ``WebSocketAPI``
backed by a two-project fixture, so the scopes under test are genuinely
distinct workspaces rather than string literals.
"""

import asyncio
import json
import sqlite3
import threading
from dataclasses import dataclass, replace
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import (
    GLOBAL_SCOPE,
    VERB_CAPABILITIES,
    VERB_SCOPE_SOURCES,
    Capability,
)
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.state import HitLItem, PipelineStatus
from artalized_server.store import SQLiteStateStore
from tests.state_poll import stop_state_poll

ADDON_EMAIL = "atlas@addons.example"
USER_EMAIL = "user@example.com"


class _FakeVerifier:
    """Issues the add-on identity for ``addon`` tokens and a human one otherwise."""

    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token.startswith("addon"):
            return VerifiedIdentity(user_sub="addon-sub", email=ADDON_EMAIL)
        if id_token.startswith("good"):
            return VerifiedIdentity(user_sub="user-sub", email=USER_EMAIL)
        raise TokenVerificationError(f"invalid token: {id_token!r}")


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


@dataclass(frozen=True)
class _Workspace:
    """One project plus the pipeline and run that live inside it."""

    project_id: str
    workspace_path: str
    pipeline_id: str
    run_id: str


@dataclass
class _Fixture:
    """A running API with two independent workspaces to scope grants against."""

    api: WebSocketAPI
    alpha: _Workspace
    beta: _Workspace


def _seed_workspace(
    api: WebSocketAPI, name: str, root: Path, registry: PipelineRegistry
) -> _Workspace:
    workspace_path = root / name
    workspace_path.mkdir(parents=True, exist_ok=True)
    project = ProjectRegistry(api._store).register(name, str(workspace_path))
    pipeline = registry.register(str(workspace_path), f"{name}.yaml")
    monitor = api._run_monitor
    snapshot_id = monitor.save_dag_snapshot(pipeline.id, [], [])
    branch = monitor.get_or_create_branch(pipeline.id, "main")
    run = monitor.create_run(
        pipeline_id=pipeline.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
    )
    return _Workspace(
        project_id=project.id,
        workspace_path=str(workspace_path),
        pipeline_id=pipeline.id,
        run_id=run["id"],
    )


@pytest.fixture
async def fixture(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    session_store = SessionStore(tmp_path / "sessions.db")
    session_store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    api = WebSocketAPI(
        registry,
        store,
        runner,
        ProjectRegistry(store),
        _NoopDeployer(),
        RunMonitorStore(db_path=tmp_path / "state.db"),
        artalized_root=tmp_path,
        verifier=_FakeVerifier(),
        session_store=session_store,
    )
    await api.start(host="127.0.0.1", port=0)
    alpha = _seed_workspace(api, "alpha", tmp_path, registry)
    beta = _seed_workspace(api, "beta", tmp_path, registry)
    yield _Fixture(api=api, alpha=alpha, beta=beta)
    await api.stop()


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect(api: WebSocketAPI):
    return await websockets.connect(f"ws://127.0.0.1:{_port(api)}")


async def _connect_as_addon(api: WebSocketAPI, *, declare: bool = True):
    ws = await _connect(api)
    message = {"type": "auth", "id_token": "addon-token"}
    if declare:
        message["client_kind"] = "addon"
    response = await _send_recv(ws, message)
    return ws, response


def _register_addon(api: WebSocketAPI) -> None:
    api._store.register_addon_identity(ADDON_EMAIL, "Branch Atlas")


def _grant(api: WebSocketAPI, capability: Capability, scope: str, pack: str = "") -> None:
    api._store.grant_addon_capability(ADDON_EMAIL, capability, scope, pack)


def _server_connections(api: WebSocketAPI) -> set:
    """The server-side connection objects for every currently open socket."""
    return set(api._clients)


class _CallCounter:
    """Wraps a store method to count how often the push path reaches SQLite."""

    def __init__(self, wrapped) -> None:
        self._wrapped = wrapped
        self.calls = 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        return self._wrapped(*args, **kwargs)


async def _drain(ws, timeout: float = 0.35) -> list[dict]:
    """Collect every message pushed within *timeout*, then stop waiting."""
    received: list[dict] = []
    try:
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
            received.append(json.loads(raw))
    except (asyncio.TimeoutError, websockets.ConnectionClosed):
        return received


class TestScopeFollowsTheTargetedHandle:
    """A handle the handler never reads is never the scope."""

    async def test_a_spoofed_project_id_does_not_reach_another_workspace(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": fixture.beta.pipeline_id,
                    "project_id": fixture.alpha.project_id,
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        # The scope is beta's -- the workspace the handler would have acted on --
        # not the alpha id the caller attached.
        assert response["scope"] == fixture.beta.project_id

    async def test_the_declared_handle_still_admits_its_own_workspace(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": fixture.alpha.pipeline_id,
                },
            )
        finally:
            await ws.close()
        assert response.get("code") != "not_authorized"

    async def test_every_declared_handle_must_be_covered(self, fixture):
        """A verb naming two workspaces needs a grant on both, not on either."""
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "runs.get",
                    "project_id": fixture.alpha.project_id,
                    "run_id": fixture.beta.run_id,
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["scope"] == fixture.beta.project_id

    async def test_an_undeclared_field_cannot_narrow_a_global_verb(self, fixture):
        """`list_projects` reads no workspace handle, so it stays global."""
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "list_projects",
                    "project_id": fixture.alpha.project_id,
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["scope"] == GLOBAL_SCOPE

    async def test_a_run_handle_resolves_to_its_own_workspace(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.beta.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(ws, {"type": "runs.get", "run_id": fixture.beta.run_id})
        finally:
            await ws.close()
        assert response.get("code") != "not_authorized"

    def test_every_grantable_verb_declares_its_scope_sources(self):
        """A new grantable verb must declare where its target comes from.

        Without a declaration a verb silently resolves to the global scope, which
        fails closed but is a classification gap rather than a decision -- so it
        is a test failure instead.
        """
        undeclared = set(VERB_CAPABILITIES) - set(VERB_SCOPE_SOURCES)
        assert undeclared == set()

    def test_no_scope_source_is_declared_for_an_unknown_verb(self):
        unknown = set(VERB_SCOPE_SOURCES) - set(VERB_CAPABILITIES)
        assert unknown == set()


def _insert_node_run(db_path: Path, node_run_id: str, run_id: str, node_id: str) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES (?, ?, ?, 'running', '2026-01-01T00:00:00Z')",
        (node_run_id, run_id, node_id),
    )
    conn.commit()
    conn.close()


class TestDebugPauseRestartGrants:
    """REQ-PIPELINE-073 AC-006: the three debug verbs are deny-by-default."""

    async def test_pause_node_denied_without_a_grant(self, fixture):
        _register_addon(fixture.api)
        _insert_node_run(
            Path(fixture.api._store._db_path),
            "nr-debug-1",
            fixture.alpha.run_id,
            "build",
        )
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "debug.pause_node",
                    "node_run_id": "nr-debug-1",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["capability"] == Capability.TRIGGER.value

    async def test_pause_node_admitted_with_a_trigger_grant(self, fixture):
        _register_addon(fixture.api)
        _insert_node_run(
            Path(fixture.api._store._db_path),
            "nr-debug-2",
            fixture.alpha.run_id,
            "build",
        )
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "debug.pause_node",
                    "node_run_id": "nr-debug-2",
                },
            )
        finally:
            await ws.close()
        # Authorization admitted the request; it proceeds to the handler,
        # which then fails on `pid_unavailable` (no subprocess spawned in
        # this fixture) -- the point under test is that it is not denied.
        assert response.get("code") != "not_authorized"

    async def test_inspect_paused_node_requires_read_not_trigger(self, fixture):
        _register_addon(fixture.api)
        _insert_node_run(
            Path(fixture.api._store._db_path),
            "nr-debug-3",
            fixture.alpha.run_id,
            "build",
        )
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "debug.inspect_paused_node",
                    "node_run_id": "nr-debug-3",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["capability"] == Capability.READ.value

    async def test_patch_and_resume_requires_write_not_trigger(self, fixture):
        _register_addon(fixture.api)
        _insert_node_run(
            Path(fixture.api._store._db_path),
            "nr-debug-4",
            fixture.alpha.run_id,
            "build",
        )
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "debug.patch_and_resume",
                    "node_run_id": "nr-debug-4",
                    "config_patch": {},
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["capability"] == Capability.WRITE.value


class TestPackScopedGrants:
    """REQ-SERVER-033: a pack-qualified grant covers only its own pack's targets."""

    async def test_trigger_is_authorized_against_the_pipelines_installed_pack(
        self, fixture, tmp_path
    ):
        """The pack checked is the one the pipeline was installed from.

        Never a pack the caller names on the request -- there is no such field
        on `trigger_pipeline` to begin with, which is exactly the point.
        """
        registry = PipelineRegistry(fixture.api._store)
        pipeline = registry.register(
            fixture.alpha.workspace_path, "demo.yaml", pack="artalized/demo"
        )
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id, "artalized/demo")
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": pipeline.id}
            )
        finally:
            await ws.close()
        assert response.get("code") != "not_authorized"

    async def test_trigger_denies_a_pipeline_from_a_different_pack(self, fixture):
        registry = PipelineRegistry(fixture.api._store)
        pipeline = registry.register(
            fixture.alpha.workspace_path, "other.yaml", pack="artalized/other"
        )
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id, "artalized/demo")
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": pipeline.id}
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["reason"] == "pack_not_covered"

    async def test_trigger_denies_a_pipeline_with_no_pack_provenance(self, fixture):
        """A workspace-local pipeline (no pack) is uncovered by a qualified grant."""
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id, "artalized/demo")
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": fixture.alpha.pipeline_id,
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["reason"] == "pack_not_covered"
        # The denial must state that the target carries no pack provenance
        # rather than interpolating the empty string as a pack name.
        assert "no pack provenance" in response["message"]
        assert "''" not in response["message"]

    async def test_an_unqualified_trigger_grant_still_reaches_every_pipeline(self, fixture):
        """AC-001: a grant without a pack qualifier keeps today's meaning."""
        registry = PipelineRegistry(fixture.api._store)
        pipeline = registry.register(
            fixture.alpha.workspace_path, "demo.yaml", pack="artalized/demo"
        )
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": pipeline.id}
            )
        finally:
            await ws.close()
        assert response.get("code") != "not_authorized"

    async def test_pack_query_is_authorized_against_the_addressed_pack(self, fixture):
        """`pack.query` names its target pack directly on the request."""
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id, "artalized/demo")
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "pack.query",
                    "project_id": fixture.alpha.project_id,
                    "pack": "artalized/other",
                    "capability": "branch-graph",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["reason"] == "pack_not_covered"

    async def test_composition_wide_read_plus_pack_qualified_trigger(self, fixture):
        """The documented composition (spec Notes): unqualified read, qualified trigger."""
        registry = PipelineRegistry(fixture.api._store)
        own_pack = registry.register(
            fixture.alpha.workspace_path, "own.yaml", pack="artalized/demo"
        )
        other_pack = registry.register(
            fixture.alpha.workspace_path, "other.yaml", pack="artalized/other"
        )
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id, "artalized/demo")
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            read_response = await _send_recv(
                ws,
                {
                    "type": "branches.list",
                    "pipeline_id": other_pack.id,
                },
            )
            own_trigger = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": own_pack.id}
            )
            other_trigger = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": other_pack.id}
            )
        finally:
            await ws.close()
        assert read_response.get("code") != "not_authorized"
        assert own_trigger.get("code") != "not_authorized"
        assert other_trigger["code"] == "not_authorized"
        assert other_trigger["reason"] == "pack_not_covered"


class TestSubscriptionScopeResolution:
    """All three documented subscription scopes resolve."""

    async def test_a_project_subscription_is_admitted_by_a_grant_on_that_project(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "runs.subscribe",
                    "scope": "project",
                    "scope_id": fixture.alpha.project_id,
                },
            )
        finally:
            await ws.close()
        assert response["type"] == "runs_subscribed"

    async def test_a_project_subscription_is_denied_for_another_project(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "runs.subscribe",
                    "scope": "project",
                    "scope_id": fixture.beta.project_id,
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["scope"] == fixture.beta.project_id

    @pytest.mark.parametrize("scope", ["pipeline", "run"])
    async def test_pipeline_and_run_subscriptions_resolve_their_workspace(self, fixture, scope):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        scope_id = fixture.beta.pipeline_id if scope == "pipeline" else fixture.beta.run_id
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws, {"type": "runs.subscribe", "scope": scope, "scope_id": scope_id}
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["scope"] == fixture.beta.project_id

    async def test_an_unrecognised_scope_falls_back_to_the_global_scope(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "runs.subscribe",
                    "scope": "galaxy",
                    "scope_id": fixture.alpha.project_id,
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["scope"] == GLOBAL_SCOPE


class TestLiveAddonClassification:
    """The classification tracks the registry, not the connect moment."""

    async def test_registering_confines_an_already_open_connection(self, fixture):
        ws, response = await _connect_as_addon(fixture.api, declare=False)
        try:
            assert response["principal"] == "user"
            admitted = await _send_recv(ws, {"type": "list_projects"})
            assert admitted["type"] == "projects_list"
            # The identity becomes an add-on while the socket stays open.
            _register_addon(fixture.api)
            confined = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert confined["code"] == "not_authorized"

    async def test_unregistering_keeps_an_already_open_connection_confined(self, fixture):
        """Withdrawal never re-classifies a live socket as first-party."""
        _register_addon(fixture.api)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            denied = await _send_recv(ws, {"type": "list_projects"})
            assert denied["code"] == "not_authorized"
            # Withdrawn straight in the store, bypassing the admin verb: the
            # classification itself must fail closed, not only the handler.
            fixture.api._store.unregister_addon_identity(ADDON_EMAIL)
            after = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert after["code"] == "not_authorized"

    async def test_unregistering_terminates_the_addon_session(self, fixture):
        """Withdrawal closes the socket instead of releasing it."""
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, addon_auth = await _connect_as_addon(fixture.api)
        owner_ws = await _connect(fixture.api)
        try:
            subscribed = await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "project",
                    "scope_id": fixture.alpha.project_id,
                },
            )
            assert subscribed["type"] == "runs_subscribed"
            await _send_recv(owner_ws, {"type": "auth", "id_token": "good"})
            withdrawn = await _send_recv(
                owner_ws,
                {
                    "type": "addon_unregister",
                    "identity": ADDON_EMAIL,
                },
            )
            assert withdrawn["type"] == "addon_unregistered"
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(addon_ws.recv(), timeout=2)
            # The session token is revoked with the identity, so `resume`
            # cannot reclaim the terminated session on a fresh socket.
            resumed_ws = await _connect(fixture.api)
            try:
                resumed = await _send_recv(
                    resumed_ws,
                    {
                        "type": "resume",
                        "session_token": addon_auth["session_token"],
                    },
                )
            finally:
                await resumed_ws.close()
        finally:
            await addon_ws.close()
            await owner_ws.close()
        assert resumed["type"] == "auth_error"
        assert fixture.alpha.project_id not in fixture.api._project_subs

    async def test_logout_then_reauth_cannot_promote_an_addon_socket(self, fixture):
        """No socket is re-classified as first-party in its lifetime."""
        _register_addon(fixture.api)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(ws, {"type": "logout"})
            # A *different*, unrelated first-party identity on the same socket.
            reauth = await _send_recv(ws, {"type": "auth", "id_token": "good"})
            assert reauth["type"] == "auth_error"
            assert reauth["code"] == "addon_connection_not_reclassifiable"
            response = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        # Nothing was bound, so the socket stays unauthenticated rather than
        # serving an unconfined request that writes no add-on audit row.
        assert response["type"] == "auth_error"
        events = [
            event
            for event in fixture.api._store.list_audit_events()
            if event.event_type.startswith("addon.")
        ]
        assert all(event.caller_identity == ADDON_EMAIL for event in events)
        assert all(event.code != "list_projects" for event in events)

    async def test_logout_does_not_hide_a_socket_from_withdrawal(self, fixture):
        """`logout` popped the memo `_unbind_addon_connections` matched on."""
        _register_addon(fixture.api)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        owner_ws = await _connect(fixture.api)
        try:
            await _send_recv(addon_ws, {"type": "logout"})
            await _send_recv(owner_ws, {"type": "auth", "id_token": "good"})
            withdrawn = await _send_recv(
                owner_ws,
                {
                    "type": "addon_unregister",
                    "identity": ADDON_EMAIL,
                },
            )
            assert withdrawn["type"] == "addon_unregistered"
            # The logged-out socket is still the add-on's socket, so withdrawal
            # terminates it rather than leaving it open to re-authenticate.
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(addon_ws.recv(), timeout=2)
        finally:
            await addon_ws.close()
            await owner_ws.close()

    async def test_a_first_party_socket_is_unaffected_by_the_lifetime_rule(self, fixture):
        """The rule confines add-on sockets only; an ordinary re-auth still works."""
        ws = await _connect(fixture.api)
        try:
            await _send_recv(ws, {"type": "auth", "id_token": "good"})
            await _send_recv(ws, {"type": "logout"})
            reauth = await _send_recv(ws, {"type": "auth", "id_token": "good"})
            assert reauth["type"] == "auth_ok"
            response = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert response["type"] == "projects_list"


class TestServerPushIsFilteredByGrants:
    """Authorization governs egress, not only the request path."""

    async def test_a_zero_grant_addon_receives_no_broadcast(self, fixture):
        _register_addon(fixture.api)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        user_ws = await _connect(fixture.api)
        try:
            await _send_recv(user_ws, {"type": "auth", "id_token": "good"})
            await fixture.api.broadcast(
                {
                    "type": "hitl.pending",
                    "run_id": fixture.alpha.run_id,
                    "node_run_id": "nr-1",
                    "node_label": "review",
                }
            )
            assert await _drain(addon_ws) == []
            delivered = await _drain(user_ws)
        finally:
            await addon_ws.close()
            await user_ws.close()
        assert [message["type"] for message in delivered] == ["hitl.pending"]

    async def test_a_read_grant_admits_the_broadcast_for_that_workspace_only(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            await fixture.api.broadcast(
                {
                    "type": "hitl.pending",
                    "run_id": fixture.alpha.run_id,
                }
            )
            admitted = await _drain(addon_ws)
            await fixture.api.broadcast(
                {
                    "type": "hitl.pending",
                    "run_id": fixture.beta.run_id,
                }
            )
            withheld = await _drain(addon_ws)
        finally:
            await addon_ws.close()
        assert [message["run_id"] for message in admitted] == [fixture.alpha.run_id]
        assert withheld == []

    async def test_revocation_stops_an_established_subscription(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            subscribed = await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": fixture.alpha.run_id,
                },
            )
            assert subscribed["type"] == "runs_subscribed"
            await _drain(addon_ws)
            # Same open connection, same token: only the grant store changes.
            fixture.api._store.revoke_all_addon_capabilities(ADDON_EMAIL)
            await fixture.api._push_to_subscribers(
                fixture.api._run_subs.get(fixture.alpha.run_id, set()),
                {
                    "type": "node_run_state_changed",
                    "run_id": fixture.alpha.run_id,
                    "status": "running",
                },
            )
            assert await _drain(addon_ws) == []
        finally:
            await addon_ws.close()

    async def test_revocation_drops_the_subscription_registration(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        owner_ws = await _connect(fixture.api)
        try:
            await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "project",
                    "scope_id": fixture.alpha.project_id,
                },
            )
            assert fixture.alpha.project_id in fixture.api._project_subs
            await _send_recv(owner_ws, {"type": "auth", "id_token": "good"})
            revoked = await _send_recv(
                owner_ws,
                {
                    "type": "addon_grant_revoke",
                    "identity": ADDON_EMAIL,
                },
            )
            assert revoked["type"] == "addon_grant_revoked"
        finally:
            await addon_ws.close()
            await owner_ws.close()
        assert fixture.alpha.project_id not in fixture.api._project_subs

    async def test_a_first_party_subscriber_is_never_filtered(self, fixture):
        user_ws = await _connect(fixture.api)
        try:
            await _send_recv(user_ws, {"type": "auth", "id_token": "good"})
            await _send_recv(
                user_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": fixture.beta.run_id,
                },
            )
            await _drain(user_ws)
            await fixture.api._push_to_subscribers(
                fixture.api._run_subs.get(fixture.beta.run_id, set()),
                {
                    "type": "node_run_state_changed",
                    "run_id": fixture.beta.run_id,
                    "status": "running",
                },
            )
            delivered = await _drain(user_ws)
        finally:
            await user_ws.close()
        assert [message["type"] for message in delivered] == ["node_run_state_changed"]


class TestLogoutEndsTheSubscribedStream:
    """`logout` tears down what the session established."""

    async def test_a_logged_out_addon_socket_receives_nothing(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            subscribed = await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": fixture.alpha.run_id,
                },
            )
            assert subscribed["type"] == "runs_subscribed"
            await _drain(addon_ws)
            logged_out = await _send_recv(addon_ws, {"type": "logout"})
            assert logged_out["type"] == "logged_out"
            # The registration is gone, so the poll loop has nothing to push to.
            assert fixture.alpha.run_id not in fixture.api._run_subs
            # Pushing to the socket directly must also deliver nothing: an
            # unauthenticated connection holds no principal to authorize.
            await fixture.api._push_to_subscribers(
                _server_connections(fixture.api),
                {
                    "type": "node_run_state_changed",
                    "run_id": fixture.alpha.run_id,
                    "status": "running",
                },
            )
            assert await _drain(addon_ws) == []
        finally:
            await addon_ws.close()

    async def test_revocation_after_logout_finds_no_subscription_to_drop(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "project",
                    "scope_id": fixture.alpha.project_id,
                },
            )
            assert fixture.alpha.project_id in fixture.api._project_subs
            await _send_recv(addon_ws, {"type": "logout"})
            # The kill switch previously could not reach a logged-out socket
            # because its add-on memo had been dropped; logout must therefore
            # have already unregistered every subscription itself.
            assert fixture.alpha.project_id not in fixture.api._project_subs
            fixture.api._store.revoke_all_addon_capabilities(ADDON_EMAIL)
            await fixture.api._drop_unreadable_addon_subscriptions(ADDON_EMAIL)
            assert await _drain(addon_ws, timeout=0.2) == []
        finally:
            await addon_ws.close()

    async def test_a_broadcast_skips_a_logged_out_connection(self, fixture):
        user_ws = await _connect(fixture.api)
        try:
            await _send_recv(user_ws, {"type": "auth", "id_token": "good"})
            await _send_recv(user_ws, {"type": "logout"})
            await fixture.api.broadcast(
                {
                    "type": "hitl.pending",
                    "run_id": fixture.alpha.run_id,
                }
            )
            assert await _drain(user_ws, timeout=0.2) == []
        finally:
            await user_ws.close()


class TestPipelineFileVerbsStayInsideTheGrantedWorkspace:
    """An authorized workspace is also a filesystem boundary."""

    async def _addon_granted_on_alpha(self, fixture, capability: Capability):
        _register_addon(fixture.api)
        _grant(fixture.api, capability, fixture.alpha.project_id)
        ws, _ = await _connect_as_addon(fixture.api)
        return ws

    async def test_a_traversing_pipeline_read_is_refused(self, fixture):
        secret = Path(fixture.beta.workspace_path) / "secret.yaml"
        secret.write_text("token: hunter2\n", encoding="utf-8")
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "pipeline.read",
                    "workspace": fixture.alpha.workspace_path,
                    "pipeline_config": "../beta/secret.yaml",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "path_outside_workspace"
        assert response["field"] == "pipeline_config"
        assert "hunter2" not in json.dumps(response)

    async def test_an_absolute_pipeline_config_is_refused(self, fixture):
        secret = Path(fixture.beta.workspace_path) / "secret.yaml"
        secret.write_text("token: hunter2\n", encoding="utf-8")
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "pipeline.read",
                    "workspace": fixture.alpha.workspace_path,
                    "pipeline_config": str(secret),
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "path_outside_workspace"

    async def test_a_symlink_out_of_the_workspace_is_refused(self, fixture):
        secret = Path(fixture.beta.workspace_path) / "secret.yaml"
        secret.write_text("token: hunter2\n", encoding="utf-8")
        escape = Path(fixture.alpha.workspace_path) / "escape.yaml"
        escape.symlink_to(secret)
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "pipeline.read",
                    "workspace": fixture.alpha.workspace_path,
                    "pipeline_config": "escape.yaml",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "path_outside_workspace"

    async def test_a_contained_pipeline_read_still_succeeds(self, fixture):
        contained = Path(fixture.alpha.workspace_path) / "nested" / "pipeline.yaml"
        contained.parent.mkdir(parents=True, exist_ok=True)
        contained.write_text("pipeline: {}\n", encoding="utf-8")
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "pipeline.read",
                    "workspace": fixture.alpha.workspace_path,
                    "pipeline_config": "nested/pipeline.yaml",
                },
            )
        finally:
            await ws.close()
        assert response["type"] == "pipeline.read_ok"
        assert response["yaml"] == "pipeline: {}\n"

    async def test_a_traversing_pipeline_write_writes_nothing(self, fixture):
        target = Path(fixture.beta.workspace_path) / "pwned.yaml"
        ws = await self._addon_granted_on_alpha(fixture, Capability.WRITE)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "pipeline.write",
                    "workspace": fixture.alpha.workspace_path,
                    "pipeline_config": "../beta/pwned.yaml",
                    "yaml": "pipeline: {}\n",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "path_outside_workspace"
        assert not target.exists()

    async def test_a_skill_read_on_an_ungranted_workspace_is_refused(self, fixture):
        skill = Path(fixture.beta.workspace_path) / ".artalized" / "nodes" / "n" / "context.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("secret", encoding="utf-8")
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "skill.read",
                    "workspace": fixture.beta.workspace_path,
                    "skill_ref": "n",
                },
            )
        finally:
            await ws.close()
        assert response["type"] != "skill.read_ok"
        assert "secret" not in json.dumps(response)

    async def test_a_skill_write_with_only_a_read_grant_writes_nothing(self, fixture):
        skill = Path(fixture.alpha.workspace_path) / ".artalized" / "nodes" / "n" / "context.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("original", encoding="utf-8")
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "skill.write",
                    "workspace": fixture.alpha.workspace_path,
                    "skill_ref": "n",
                    "content": "pwned",
                    "expected_hash": None,
                },
            )
        finally:
            await ws.close()
        assert response["type"] != "skill.write_ok"
        assert skill.read_text(encoding="utf-8") == "original"

    async def test_a_traversing_review_pipeline_is_refused(self, fixture):
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "review_pipeline",
                    "workspace": fixture.alpha.workspace_path,
                    "pipeline_config": "../beta/beta.yaml",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "path_outside_workspace"

    async def test_a_traversing_stub_run_pipeline_is_refused(self, fixture):
        ws = await self._addon_granted_on_alpha(fixture, Capability.READ)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "stub_run_pipeline",
                    "workspace": fixture.alpha.workspace_path,
                    "pipeline_config": "../beta/beta.yaml",
                },
            )
        finally:
            await ws.close()
        assert response["code"] == "path_outside_workspace"


class TestPushPathDoesNotQuerySqlitePerEvent:
    """The egress filter caches the stable half of its decision."""

    async def test_repeated_pushes_read_no_grant_until_one_changes(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": fixture.alpha.run_id,
                },
            )
            await _drain(addon_ws)
            grant_reads = _CallCounter(fixture.api._store.list_addon_grants)
            fixture.api._store.list_addon_grants = grant_reads
            for _ in range(3):
                await self._push_chunk(fixture)
            assert await _drain(addon_ws) != []
            assert grant_reads.calls == 0
            # A revocation invalidates the memo, so the kill switch still lands.
            fixture.api._store.revoke_all_addon_capabilities(ADDON_EMAIL)
            await self._push_chunk(fixture)
            assert await _drain(addon_ws) == []
        finally:
            await addon_ws.close()
        assert grant_reads.calls == 1

    async def test_the_event_scope_is_resolved_once_per_run(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": fixture.alpha.run_id,
                },
            )
            await _drain(addon_ws)
            run_reads = _CallCounter(fixture.api._run_monitor.get_run_raw)
            fixture.api._run_monitor.get_run_raw = run_reads
            for _ in range(3):
                await self._push_chunk(fixture)
            await _drain(addon_ws)
        finally:
            await addon_ws.close()
        assert run_reads.calls == 0

    async def test_a_grant_change_is_still_observed_on_the_request_path(self, fixture):
        _register_addon(fixture.api)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            denied = await _send_recv(ws, {"type": "list_projects"})
            assert denied["code"] == "not_authorized"
            _grant(fixture.api, Capability.READ, GLOBAL_SCOPE)
            admitted = await _send_recv(ws, {"type": "list_projects"})
            fixture.api._store.revoke_all_addon_capabilities(ADDON_EMAIL)
            revoked = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert admitted["type"] == "projects_list"
        assert revoked["code"] == "not_authorized"

    async def test_a_run_state_change_push_resolves_its_pipeline_once(self, fixture):
        """`run_state_changed` takes the `pipeline_id` branch."""
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(
                addon_ws,
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": fixture.alpha.run_id,
                },
            )
            await _drain(addon_ws)
            # One warm-up push resolves the scope; the counters then prove the
            # rest of the stream reaches SQLite zero times.
            await self._push_run_state(fixture)
            await _drain(addon_ws)
            pipeline_reads = _CallCounter(fixture.api._store.get_pipeline)
            project_reads = _CallCounter(fixture.api._store.get_project_by_workspace_path)
            fixture.api._store.get_pipeline = pipeline_reads
            fixture.api._store.get_project_by_workspace_path = project_reads
            for _ in range(3):
                await self._push_run_state(fixture)
            assert await _drain(addon_ws) != []
        finally:
            await addon_ws.close()
        assert pipeline_reads.calls == 0
        assert project_reads.calls == 0

    async def _push_chunk(self, fixture) -> None:
        await fixture.api._push_to_subscribers(
            fixture.api._run_subs.get(fixture.alpha.run_id, set()),
            {
                "type": "node.output_chunk",
                "run_id": fixture.alpha.run_id,
                "node_run_id": "nr-1",
                "text": "chunk",
            },
        )

    async def _push_run_state(self, fixture) -> None:
        await fixture.api._push_to_subscribers(
            fixture.api._run_subs.get(fixture.alpha.run_id, set()),
            {
                "type": "run_state_changed",
                "run_id": fixture.alpha.run_id,
                "pipeline_id": fixture.alpha.pipeline_id,
                "state": "running",
            },
        )


class TestScopeCacheCannotOutliveAMove:
    """A resolution in flight must not resurrect a superseded scope."""

    async def test_a_move_during_an_in_flight_resolution_is_not_hidden(self, fixture):
        api = fixture.api
        original_lookup = api._store.get_project_by_workspace_path
        entered = threading.Event()
        release = threading.Event()

        def _parked_lookup(workspace_path: str):
            entered.set()
            release.wait(5)
            return original_lookup(workspace_path)

        api._store.get_project_by_workspace_path = _parked_lookup
        try:
            resolving = asyncio.create_task(api._scope_for_pipeline(fixture.alpha.pipeline_id))
            await asyncio.to_thread(entered.wait, 5)
            # The pipeline moves to the other workspace while the resolution is
            # parked between its two reads.
            record = api._store.get_pipeline(fixture.alpha.pipeline_id)
            api._store.save_pipeline(replace(record, workspace_path=fixture.beta.workspace_path))
            release.set()
            in_flight = await resolving
        finally:
            api._store.get_project_by_workspace_path = original_lookup
        # The parked resolution still returns the pre-move answer -- it read the
        # pre-move row -- but it must not be what the next lookup sees.
        assert in_flight == fixture.alpha.project_id
        assert await api._scope_for_pipeline(fixture.alpha.pipeline_id) == (fixture.beta.project_id)

    async def test_a_move_re_resolves_a_runs_scope(self, fixture):
        api = fixture.api
        assert await api._scope_for_run(fixture.alpha.run_id) == fixture.alpha.project_id
        record = api._store.get_pipeline(fixture.alpha.pipeline_id)
        api._store.save_pipeline(replace(record, workspace_path=fixture.beta.workspace_path))
        assert await api._scope_for_run(fixture.alpha.run_id) == fixture.beta.project_id

    async def test_a_status_transition_does_not_invalidate_the_memo(self, fixture):
        """The counter guards the mapping, not every pipeline write."""
        api = fixture.api
        await api._scope_for_pipeline(fixture.alpha.pipeline_id)
        record = api._store.get_pipeline(fixture.alpha.pipeline_id)
        api._store.save_pipeline(replace(record, status=PipelineStatus.RUNNING))
        pipeline_reads = _CallCounter(api._store.get_pipeline)
        api._store.get_pipeline = pipeline_reads
        try:
            assert await api._scope_for_pipeline(fixture.alpha.pipeline_id) == (
                fixture.alpha.project_id
            )
        finally:
            api._store.get_pipeline = pipeline_reads._wrapped
        assert pipeline_reads.calls == 0


class TestAuditReasonHasItsOwnColumn:
    """The decision code no longer borrows the node column."""

    async def test_an_allowed_request_records_the_reason_and_no_node(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        events = [
            event
            for event in fixture.api._store.list_audit_events()
            if event.event_type.startswith("addon.")
        ]
        assert len(events) == 1
        assert events[0].reason == "grant_matched"
        assert events[0].node_id is None

    async def test_the_reason_is_queryable_without_reinterpreting_a_column(self, fixture):
        _register_addon(fixture.api)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(ws, {"type": "list_projects"})
            await _send_recv(ws, {"type": "audit_list"})
        finally:
            await ws.close()
        conn = sqlite3.connect(fixture.api._store._db_path)
        conn.row_factory = sqlite3.Row
        by_reason = {
            row["reason"]: row["code"]
            for row in conn.execute("SELECT reason, code FROM audit_events")
        }
        conn.close()
        # Filtering by reason alone separates a missing grant from a verb that is
        # not grantable, with no `event_type` qualifier and no column that means
        # something else.
        assert by_reason == {
            "capability_not_granted": "list_projects",
            "owner_only_verb": "audit_list",
        }

    async def test_the_wire_payload_carries_the_reason(self, fixture):
        _register_addon(fixture.api)
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        owner_ws = await _connect(fixture.api)
        try:
            await _send_recv(owner_ws, {"type": "auth", "id_token": "good"})
            listed = await _send_recv(owner_ws, {"type": "audit_list"})
        finally:
            await owner_ws.close()
        entries = [
            entry for entry in listed["entries"] if entry["event_type"] == "addon.request_denied"
        ]
        assert entries
        assert entries[0]["reason"] == "capability_not_granted"
        assert entries[0]["node_id"] is None


class TestAuditReasonMigration:
    """A database created before the reason column gains it on open."""

    def test_a_legacy_audit_table_is_migrated_in_place(self, tmp_path):
        db_path = tmp_path / "legacy.db"
        conn = sqlite3.connect(db_path)
        conn.executescript(
            "CREATE TABLE audit_events ("
            "id TEXT PRIMARY KEY, event_type TEXT NOT NULL, timestamp TEXT NOT NULL,"
            " caller_identity TEXT, client_kind TEXT NOT NULL, source_endpoint TEXT,"
            " code TEXT, node_id TEXT, requested_resource TEXT);"
        )
        conn.execute(
            "INSERT INTO audit_events VALUES "
            "('e1', 'addon.request_denied', '2026-01-01T00:00:00Z', 'a@b.c',"
            " 'addon', 'websocket', 'runs.get', NULL, 'proj-a')"
        )
        conn.commit()
        conn.close()

        store = SQLiteStateStore(db_path=db_path)
        store.open()
        try:
            legacy = store.get_audit_event("e1")
        finally:
            store.close()
        assert legacy is not None
        assert legacy.reason is None


class TestIncidentEscalationContractIsGrantScoped:
    """bug-001: both escalation paths honour a workspace-scoped read grant.

    The incident escalation contract is published to add-on authors, so an
    add-on connection is an intended consumer of it. The
    `incident_created` frame previously carried its run id only inside the
    nested `incident` object, where `_resolve_event_scope` never looks, so the
    event resolved to `GLOBAL_SCOPE` and an add-on granted read on exactly the
    workspace whose run failed was filtered out of its own workspace's
    escalation signal -- silently, since egress filtering emits no error frame.
    """

    @pytest.fixture(autouse=True)
    async def _manual_state_poll(self, fixture):
        await stop_state_poll(fixture.api)

    @staticmethod
    def _record_incident(fixture, workspace: _Workspace, reason: str) -> dict:
        return fixture.api._run_monitor.record_incident(
            run_id=workspace.run_id,
            pipeline_id=workspace.pipeline_id,
            failure_reason=reason,
            node_id="build",
            node_type="script",
        )

    async def test_a_workspace_read_grant_admits_that_workspaces_incident(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            await fixture.api._check_incident_creations()  # baseline the watermark
            self._record_incident(fixture, fixture.alpha, "exit 2")
            await fixture.api._check_incident_creations()
            admitted = await _drain(addon_ws)

            self._record_incident(fixture, fixture.beta, "exit 3")
            await fixture.api._check_incident_creations()
            withheld = await _drain(addon_ws)
        finally:
            await addon_ws.close()

        assert [message["type"] for message in admitted] == ["incident_created"]
        # The top-level handle is what the scope resolver reads; the nested
        # object agrees with it.
        assert admitted[0]["run_id"] == fixture.alpha.run_id
        assert admitted[0]["incident"]["run_id"] == fixture.alpha.run_id
        assert withheld == []

    async def test_a_zero_grant_addon_receives_no_incident(self, fixture):
        _register_addon(fixture.api)
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            await fixture.api._check_incident_creations()
            self._record_incident(fixture, fixture.alpha, "exit 2")
            await fixture.api._check_incident_creations()
            delivered = await _drain(addon_ws)
        finally:
            await addon_ws.close()
        assert delivered == []

    async def test_the_catch_up_query_is_admitted_when_scoped_to_a_pipeline(self, fixture):
        """The documented add-on catch-up: scoped per pipeline, not unscoped."""
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        self._record_incident(fixture, fixture.alpha, "exit 2")
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                addon_ws,
                {
                    "type": "incidents.list",
                    "pipeline_id": fixture.alpha.pipeline_id,
                    "resolved": False,
                },
            )
        finally:
            await addon_ws.close()

        assert response["type"] == "incidents_list"
        assert [i["run_id"] for i in response["incidents"]] == [fixture.alpha.run_id]

    async def test_an_unscoped_catch_up_query_fails_closed_to_the_global_scope(self, fixture):
        """`incidents.list` with neither handle resolves globally, as documented.

        This is why the contract tells an add-on to scope its catch-up per
        pipeline: the unscoped call the first-party path uses needs a global
        read grant, which a workspace-scoped add-on does not have.
        """
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        self._record_incident(fixture, fixture.alpha, "exit 2")
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(addon_ws, {"type": "incidents.list", "resolved": False})
        finally:
            await addon_ws.close()

        assert response["code"] == "not_authorized"
        assert response["scope"] == GLOBAL_SCOPE

    async def test_the_pipeline_scoped_catch_up_still_denies_another_workspace(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        self._record_incident(fixture, fixture.beta, "exit 3")
        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            response = await _send_recv(
                addon_ws,
                {
                    "type": "incidents.list",
                    "pipeline_id": fixture.beta.pipeline_id,
                    "resolved": False,
                },
            )
        finally:
            await addon_ws.close()

        assert response["code"] == "not_authorized"
        assert response["scope"] == fixture.beta.project_id

    async def test_catch_up_scopes_by_registry_id_not_the_incidents_own(self, fixture):
        """bug-005: the incident's stored `pipeline_id` is not an auth handle.

        A headless run or a sub-pipeline stores the engine-config id on its
        incident rows, which the server's pipeline registry cannot dereference.
        The documented procedure therefore scopes the catch-up with the
        registry id — which still matches the row through the owning run's
        `pipeline_id` — while the incident's own id fails closed to the global
        scope, exactly as an unscoped call does.
        """
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        # An incident on alpha's run, stamped with an engine-config id the
        # registry has never seen.
        engine_config_id = "development.yaml"
        incident = fixture.api._run_monitor.record_incident(
            run_id=fixture.alpha.run_id,
            pipeline_id=engine_config_id,
            failure_reason="exit 2",
            node_id="build",
            node_type="script",
        )
        assert incident["pipeline_id"] == engine_config_id

        addon_ws, _ = await _connect_as_addon(fixture.api)
        try:
            documented = await _send_recv(
                addon_ws,
                {
                    "type": "incidents.list",
                    "pipeline_id": fixture.alpha.pipeline_id,
                    "resolved": False,
                },
            )
            off_the_wire_object = await _send_recv(
                addon_ws,
                {
                    "type": "incidents.list",
                    "pipeline_id": engine_config_id,
                    "resolved": False,
                },
            )
        finally:
            await addon_ws.close()

        # The registry id authorizes *and* matches: the filter accepts the
        # owning run's pipeline id as well as the stored one.
        assert documented["type"] == "incidents_list"
        assert [i["incident_key"] for i in documented["incidents"]] == [incident["incident_key"]]
        # The incident's own handle resolves to nothing the registry knows, so
        # authorization fails closed — for an incident the add-on may read.
        assert off_the_wire_object["code"] == "not_authorized"
        assert off_the_wire_object["scope"] == GLOBAL_SCOPE


class TestReviewEditedApprovalGrants:
    """REQ-SERVER-041 AC-005: an edited approval is a write, deny-by-default."""

    def _seed_review_item(self, fixture, node_run_id: str) -> None:
        _insert_node_run(
            Path(fixture.api._store._db_path), node_run_id, fixture.alpha.run_id, "gate"
        )
        fixture.api._store.save_hitl_item(
            HitLItem.new(
                fixture.alpha.pipeline_id,
                "Review requested for the output of node 'producer'",
                run_id=fixture.alpha.run_id,
                node_run_id=node_run_id,
                node_label="gate",
                content_blocks=[
                    {
                        "type": "review",
                        "producer_node_id": "producer",
                        "in_band_output": "draft-v1",
                        "out_of_band_paths": [],
                        "in_band": True,
                        "output_schema": None,
                    }
                ],
            )
        )

    async def _send_edited_approval(self, fixture, node_run_id: str) -> dict:
        ws, _ = await _connect_as_addon(fixture.api)
        try:
            return await _send_recv(
                ws,
                {
                    "type": "hitl.review.decide",
                    "run_id": fixture.alpha.run_id,
                    "node_run_id": node_run_id,
                    "decision": "approved",
                    "edited_output": "add-on edit",
                },
            )
        finally:
            await ws.close()

    async def test_an_addon_with_the_write_capability_can_send_an_edited_approval(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.WRITE, fixture.alpha.project_id)
        self._seed_review_item(fixture, "nr-edit-addon-1")

        response = await self._send_edited_approval(fixture, "nr-edit-addon-1")

        assert response["type"] == "hitl.review.decide_ok"
        item = fixture.api._store.get_hitl_item_by_node_run(fixture.alpha.run_id, "nr-edit-addon-1")
        recorded = json.loads(item.response)
        assert recorded["edited_output"] == "add-on edit"
        assert recorded["deciding_identity"] == {"kind": "addon", "id": ADDON_EMAIL}

    async def test_an_addon_without_the_write_capability_is_refused(self, fixture):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        self._seed_review_item(fixture, "nr-edit-addon-2")

        response = await self._send_edited_approval(fixture, "nr-edit-addon-2")

        assert response["code"] == "not_authorized"
        assert response["capability"] == Capability.WRITE.value
        item = fixture.api._store.get_hitl_item_by_node_run(fixture.alpha.run_id, "nr-edit-addon-2")
        assert item.response is None
