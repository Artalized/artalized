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

"""Governed add-on access to pack-provided capabilities.

The generic verbs are governed by the platform's existing grant model, not by
anything capability-specific. These tests therefore assert that the family
behaves like every other verb: reachable only inside granted workspaces, denied
with the structured envelope elsewhere, filtered on the push path as well as the
request path, and torn down when a grant is revoked.

Two workspaces exist throughout so that "granted" and "ungranted" are genuinely
different targets rather than the same one before and after a mutation.
"""

import asyncio
import json
import stat
from dataclasses import dataclass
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
    ScopeSource,
)
from artalized_server.pack_capabilities import CAPABILITIES_FILENAME
from artalized_server.projects import ProjectRegistry
from artalized_server.public_api import PUBLIC_API_MAJOR
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

ADDON_EMAIL = "atlas@addons.example"
USER_EMAIL = "user@example.com"

PACK_VERBS = ("pack.query", "pack.subscribe", "pack.unsubscribe")

HANDLER = """#!/usr/bin/env python3
import json, sys
json.load(sys.stdin)
print(json.dumps({"branches": ["main"]}))
"""


class _FakeVerifier:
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
    project_id: str
    root: Path


@dataclass
class _Fixture:
    api: WebSocketAPI
    alpha: _Workspace
    beta: _Workspace


def _install_pack(workspace: Path) -> None:
    """Install a pack declaring one query and one watch-driven subscribe capability."""
    pack_root = workspace / ".artalized" / "packs" / "atlas"
    pack_root.mkdir(parents=True, exist_ok=True)
    (pack_root / "manifest.json").write_text(
        json.dumps({"name": "atlas", "supported_artalized_version": "0.1.0"})
    )
    (pack_root / CAPABILITIES_FILENAME).write_text(
        json.dumps(
            {
                "capabilities": [
                    {
                        "name": "branch-graph",
                        "kind": "query",
                        "handler": {"type": "script", "path": "scripts/graph.py"},
                    },
                    {
                        "name": "branch-graph-live",
                        "kind": "subscribe",
                        "handler": {"type": "script", "path": "scripts/graph.py"},
                        "watch": {"type": "fs.change", "path": "watched/*.txt"},
                    },
                ]
            }
        )
    )
    script = pack_root / "scripts" / "graph.py"
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(HANDLER)
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    (workspace / "watched").mkdir(exist_ok=True)


def _seed_workspace(store: SQLiteStateStore, name: str, root: Path) -> _Workspace:
    workspace = root / name
    (workspace / ".artalized").mkdir(parents=True, exist_ok=True)
    _install_pack(workspace)
    project = ProjectRegistry(store).register(name, str(workspace))
    return _Workspace(project_id=project.id, root=workspace)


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
    # Watch checks are driven explicitly so a change is observed at a known
    # instant rather than racing the background cycle.
    api._pack_watch_task.cancel()
    try:
        await api._pack_watch_task
    except asyncio.CancelledError:
        pass
    api._pack_watch_task = None
    yield _Fixture(
        api=api,
        alpha=_seed_workspace(store, "alpha", tmp_path),
        beta=_seed_workspace(store, "beta", tmp_path),
    )
    await api.stop()


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_as_addon(api: WebSocketAPI):
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    await _send_recv(ws, {"type": "auth", "id_token": "addon-token", "client_kind": "addon"})
    return ws


async def _connect_as_user(api: WebSocketAPI):
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    await _send_recv(ws, {"type": "auth", "id_token": "good-token"})
    return ws


def _register_addon(api: WebSocketAPI) -> None:
    api._store.register_addon_identity(ADDON_EMAIL, "Branch Atlas")


def _grant(api: WebSocketAPI, capability: Capability, scope: str) -> None:
    api._store.grant_addon_capability(ADDON_EMAIL, capability, scope)


async def _drain(ws, timeout: float = 0.4) -> list[dict]:
    received: list[dict] = []
    try:
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
            received.append(json.loads(raw))
    except (asyncio.TimeoutError, websockets.ConnectionClosed):
        return received


def _query(workspace: _Workspace) -> dict:
    return {
        "type": "pack.query",
        "project_id": workspace.project_id,
        "pack": "atlas",
        "capability": "branch-graph",
    }


def _subscribe(workspace: _Workspace) -> dict:
    return {
        "type": "pack.subscribe",
        "project_id": workspace.project_id,
        "pack": "atlas",
        "capability": "branch-graph-live",
    }


# ---------------------------------------------------------------------------
# The verbs are classified like every other verb
# ---------------------------------------------------------------------------


class TestClassification:
    @pytest.mark.parametrize("verb", PACK_VERBS)
    def test_each_pack_verb_requires_read(self, verb: str) -> None:
        assert VERB_CAPABILITIES[verb] is Capability.READ

    @pytest.mark.parametrize("verb", PACK_VERBS)
    def test_each_pack_verb_is_scoped_by_its_project(self, verb: str) -> None:
        """The pack and capability names select what runs, never which workspace."""
        assert VERB_SCOPE_SOURCES[verb] == (ScopeSource.PROJECT_ID,)


# ---------------------------------------------------------------------------
# Ingress
# ---------------------------------------------------------------------------


class TestGrantedAccess:
    async def test_a_granted_addon_reaches_a_capability_in_scope(self, fixture) -> None:
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws = await _connect_as_addon(fixture.api)

        response = await _send_recv(ws, _query(fixture.alpha))

        assert response["type"] == "pack.query.result"
        assert response["result"]["branches"] == ["main"]
        await ws.close()

    async def test_a_globally_granted_addon_reaches_every_workspace(self, fixture) -> None:
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, GLOBAL_SCOPE)
        ws = await _connect_as_addon(fixture.api)

        assert (await _send_recv(ws, _query(fixture.alpha)))["type"] == "pack.query.result"
        assert (await _send_recv(ws, _query(fixture.beta)))["type"] == "pack.query.result"
        await ws.close()

    async def test_a_first_party_client_needs_no_grant(self, fixture) -> None:
        ws = await _connect_as_user(fixture.api)

        response = await _send_recv(ws, _query(fixture.alpha))

        assert response["type"] == "pack.query.result"
        await ws.close()


class TestDeniedAccess:
    async def test_an_ungranted_addon_is_denied_with_the_structured_envelope(self, fixture) -> None:
        _register_addon(fixture.api)
        ws = await _connect_as_addon(fixture.api)

        response = await _send_recv(ws, _query(fixture.alpha))

        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert response["reason"] == "capability_not_granted"
        assert response["verb"] == "pack.query"
        assert response["capability"] == "read"
        assert response["scope"] == fixture.alpha.project_id
        await ws.close()

    async def test_a_grant_on_one_workspace_does_not_reach_another(self, fixture) -> None:
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws = await _connect_as_addon(fixture.api)

        response = await _send_recv(ws, _query(fixture.beta))

        assert response["code"] == "not_authorized"
        assert response["scope"] == fixture.beta.project_id
        await ws.close()

    async def test_a_denied_query_never_invokes_the_handler(self, fixture) -> None:
        """Authorization runs before dispatch, so no pack code executes on denial."""
        _register_addon(fixture.api)
        ws = await _connect_as_addon(fixture.api)
        # A handler that would leave a trace if it ever ran.
        marker = fixture.alpha.root / "handler-ran.txt"
        script = fixture.alpha.root / ".artalized" / "packs" / "atlas" / "scripts" / "graph.py"
        script.write_text(
            "#!/usr/bin/env python3\n"
            "import json, sys\n"
            f"open({str(marker)!r}, 'w').write('ran')\n"
            "print(json.dumps({}))\n"
        )

        response = await _send_recv(ws, _query(fixture.alpha))

        assert response["code"] == "not_authorized"
        assert not marker.exists()
        await ws.close()

    async def test_an_ungranted_addon_cannot_subscribe(self, fixture) -> None:
        _register_addon(fixture.api)
        ws = await _connect_as_addon(fixture.api)

        response = await _send_recv(ws, _subscribe(fixture.alpha))

        assert response["code"] == "not_authorized"
        assert response["verb"] == "pack.subscribe"
        assert fixture.api._pack_subs == {}
        await ws.close()

    async def test_declaring_the_capability_as_a_pack_dependency_grants_nothing(
        self, fixture
    ) -> None:
        """A declared prerequisite is not an approval, on either pack verb.

        The manifest names exactly the capability the request addresses. If the
        declaration leaked into authorization at all, this is where it would
        show: it must be denied with the identical envelope an add-on that
        declared nothing receives.
        """
        manifest = json.dumps(
            {
                "manifest_version": 1,
                "addon": ADDON_EMAIL,
                "name": "Branch Atlas",
                "version": "0.1.0",
                "api_major": PUBLIC_API_MAJOR,
                "capabilities": [],
                "pack_dependencies": [
                    {"capability": "branch-graph", "kind": "query"},
                    {"capability": "branch-graph-live", "kind": "subscribe"},
                ],
            }
        )
        fixture.api._store.register_addon_identity(ADDON_EMAIL, "Branch Atlas", manifest)
        ws = await _connect_as_addon(fixture.api)

        query_response = await _send_recv(ws, _query(fixture.alpha))
        subscribe_response = await _send_recv(ws, _subscribe(fixture.alpha))

        for response, verb in (
            (query_response, "pack.query"),
            (subscribe_response, "pack.subscribe"),
        ):
            assert response["code"] == "not_authorized"
            assert response["reason"] == "capability_not_granted"
            assert response["verb"] == verb
            assert response["capability"] == "read"
        assert fixture.api._store.list_addon_grants(ADDON_EMAIL) == []
        await ws.close()

    async def test_a_trigger_grant_does_not_unlock_a_read_verb(self, fixture) -> None:
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.TRIGGER, fixture.alpha.project_id)
        ws = await _connect_as_addon(fixture.api)

        response = await _send_recv(ws, _query(fixture.alpha))

        assert response["code"] == "not_authorized"
        await ws.close()


# ---------------------------------------------------------------------------
# Egress and revocation
# ---------------------------------------------------------------------------


class TestSubscriptionGovernance:
    async def _subscribed_addon(self, fixture, workspace: _Workspace):
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, workspace.project_id)
        ws = await _connect_as_addon(fixture.api)
        ack = await _send_recv(ws, _subscribe(workspace))
        assert ack["type"] == "pack.subscribed"
        snapshot = json.loads(await ws.recv())
        assert snapshot["type"] == "pack.update"
        return ws

    async def test_a_granted_addon_receives_the_snapshot_and_updates(self, fixture) -> None:
        ws = await self._subscribed_addon(fixture, fixture.alpha)

        (fixture.alpha.root / "watched" / "a.txt").write_text("changed")
        await fixture.api._check_pack_capability_watches()

        assert [frame["type"] for frame in await _drain(ws)] == ["pack.update"]
        await ws.close()

    async def test_revocation_stops_an_established_stream(self, fixture) -> None:
        ws = await self._subscribed_addon(fixture, fixture.alpha)

        fixture.api._store.revoke_all_addon_capabilities(ADDON_EMAIL)
        (fixture.alpha.root / "watched" / "a.txt").write_text("changed")
        await fixture.api._check_pack_capability_watches()

        assert await _drain(ws, timeout=0.25) == []
        await ws.close()

    async def test_revocation_drops_the_subscription_registration(self, fixture) -> None:
        """Revocation is a kill switch, not a silent mute."""
        ws = await self._subscribed_addon(fixture, fixture.alpha)
        key = f"{fixture.alpha.project_id}|atlas|branch-graph-live"
        assert key in fixture.api._pack_subs

        owner = await _connect_as_user(fixture.api)
        await _send_recv(
            owner,
            {
                "type": "addon_grant_revoke",
                "identity": ADDON_EMAIL,
                "all": True,
            },
        )

        assert key not in fixture.api._pack_subs
        assert key not in fixture.api._known_pack_watch_fingerprints
        await owner.close()
        await ws.close()

    async def test_a_narrowed_grant_keeps_the_scopes_it_still_covers(self, fixture) -> None:
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, GLOBAL_SCOPE)
        ws = await _connect_as_addon(fixture.api)
        for workspace in (fixture.alpha, fixture.beta):
            await _send_recv(ws, _subscribe(workspace))
            await ws.recv()
        alpha_key = f"{fixture.alpha.project_id}|atlas|branch-graph-live"
        beta_key = f"{fixture.beta.project_id}|atlas|branch-graph-live"

        # Narrow from global to alpha only.
        owner = await _connect_as_user(fixture.api)
        await _send_recv(
            owner,
            {
                "type": "addon_grant_add",
                "identity": ADDON_EMAIL,
                "capability": "read",
                "scope": fixture.alpha.project_id,
            },
        )
        await _send_recv(
            owner,
            {
                "type": "addon_grant_revoke",
                "identity": ADDON_EMAIL,
                "capability": "read",
                "scope": GLOBAL_SCOPE,
            },
        )

        assert alpha_key in fixture.api._pack_subs
        assert beta_key not in fixture.api._pack_subs
        await owner.close()
        await ws.close()

    async def test_withdrawal_terminates_the_subscription(self, fixture) -> None:
        ws = await self._subscribed_addon(fixture, fixture.alpha)

        owner = await _connect_as_user(fixture.api)
        await _send_recv(owner, {"type": "addon_unregister", "identity": ADDON_EMAIL})

        assert fixture.api._pack_subs == {}
        await owner.close()
        await ws.close()

    async def test_an_update_is_filtered_at_push_time_for_a_revoked_addon(self, fixture) -> None:
        """Egress is re-checked per push, independent of the registration sweep."""
        ws = await self._subscribed_addon(fixture, fixture.alpha)
        key = f"{fixture.alpha.project_id}|atlas|branch-graph-live"
        subscribers = set(fixture.api._pack_subs[key])

        # Revoke directly in the store: the registration sweep does not run, so
        # only the push-path filter can stop this frame.
        fixture.api._store.revoke_all_addon_capabilities(ADDON_EMAIL)
        await fixture.api._push_to_subscribers(
            subscribers,
            fixture.api._pack_update_frame(
                fixture.alpha.project_id, "atlas", "branch-graph-live", {"branches": []}
            ),
        )

        assert await _drain(ws, timeout=0.25) == []
        await ws.close()

    async def test_a_pushed_update_reaches_a_still_granted_addon(self, fixture) -> None:
        ws = await self._subscribed_addon(fixture, fixture.alpha)
        key = f"{fixture.alpha.project_id}|atlas|branch-graph-live"

        await fixture.api._push_to_subscribers(
            set(fixture.api._pack_subs[key]),
            fixture.api._pack_update_frame(
                fixture.alpha.project_id, "atlas", "branch-graph-live", {"branches": []}
            ),
        )

        assert [frame["type"] for frame in await _drain(ws)] == ["pack.update"]
        await ws.close()


# ---------------------------------------------------------------------------
# Audit
# ---------------------------------------------------------------------------


class TestAuditTrail:
    async def test_an_allowed_capability_request_is_audited(self, fixture) -> None:
        _register_addon(fixture.api)
        _grant(fixture.api, Capability.READ, fixture.alpha.project_id)
        ws = await _connect_as_addon(fixture.api)

        await _send_recv(ws, _query(fixture.alpha))

        events = fixture.api._store.list_audit_events("addon.request_allowed")
        assert any(event.code == "pack.query" for event in events)
        await ws.close()

    async def test_a_denied_capability_request_is_audited(self, fixture) -> None:
        _register_addon(fixture.api)
        ws = await _connect_as_addon(fixture.api)

        await _send_recv(ws, _query(fixture.alpha))

        events = fixture.api._store.list_audit_events("addon.request_denied")
        denied = [event for event in events if event.code == "pack.query"]
        assert denied
        assert denied[0].requested_resource == fixture.alpha.project_id
        assert denied[0].client_kind == "addon"
        await ws.close()
