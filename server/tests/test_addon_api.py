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

"""End-to-end coverage for governed add-on authentication and authorization.

Each test wires a fresh ``WebSocketAPI`` against a per-test SQLite store and
drives it over a real WebSocket connection. Add-on identities are registered
directly in the store so the tests exercise the enforcement path rather than the
administration verbs, which have their own coverage.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import (
    GLOBAL_SCOPE,
    OWNER_ONLY_VERBS,
    UNSCOPED_VERBS,
    VERB_CAPABILITIES,
    VERB_STABILITY,
    Capability,
)
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

ADDON_EMAIL = "atlas@addons.example"
USER_EMAIL = "user@example.com"


class _FakeVerifier:
    """Issues an add-on identity for tokens prefixed ``addon``, else a human one."""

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


async def _build_api(tmp_path: Path) -> WebSocketAPI:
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
    return api


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect(api: WebSocketAPI):
    return await websockets.connect(f"ws://127.0.0.1:{_port(api)}")


async def _connect_as_addon(api: WebSocketAPI, *, declare: bool = True):
    """Open a connection authenticated as the add-on identity."""
    ws = await _connect(api)
    message = {"type": "auth", "id_token": "addon-token"}
    if declare:
        message["client_kind"] = "addon"
    response = await _send_recv(ws, message)
    return ws, response


async def _connect_as_user(api: WebSocketAPI):
    ws = await _connect(api)
    response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert response["type"] == "auth_ok"
    return ws


@pytest.fixture
async def api(tmp_path):
    api = await _build_api(tmp_path)
    yield api
    await api.stop()


def _register_addon(api: WebSocketAPI, label: str = "Branch Atlas") -> None:
    api._store.register_addon_identity(ADDON_EMAIL, label)


def _grant(api: WebSocketAPI, capability: Capability, scope: str) -> None:
    api._store.grant_addon_capability(ADDON_EMAIL, capability, scope)


class TestConnectTimeAdmission:
    async def test_unauthenticated_request_is_rejected(self, api):
        async with await _connect(api) as ws:
            response = await _send_recv(ws, {"type": "list_projects"})
        assert response["type"] == "auth_error"

    async def test_declared_addon_that_is_not_registered_is_rejected(self, api):
        ws, response = await _connect_as_addon(api)
        try:
            assert response["type"] == "auth_error"
            assert response["code"] == "addon_not_allowlisted"
        finally:
            await ws.close()

    async def test_a_rejected_addon_binds_no_session(self, api):
        ws, _ = await _connect_as_addon(api)
        try:
            # No session was bound, so the very next request is unauthenticated.
            follow_up = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert follow_up["type"] == "auth_error"

    async def test_registered_addon_connects_and_is_classified(self, api):
        _register_addon(api)
        ws, response = await _connect_as_addon(api)
        try:
            assert response["type"] == "auth_ok"
            assert response["principal"] == "addon"
        finally:
            await ws.close()

    async def test_registry_membership_not_the_declaration_decides(self, api):
        # Omitting `client_kind` must not buy first-party treatment: the
        # classification comes from the server-side registry.
        _register_addon(api)
        ws, response = await _connect_as_addon(api, declare=False)
        try:
            assert response["principal"] == "addon"
            denied = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert denied["code"] == "not_authorized"

    async def test_a_human_identity_is_not_an_addon(self, api):
        ws = await _connect_as_user(api)
        try:
            response = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert response["type"] == "projects_list"

    async def test_withdrawing_the_identity_denies_the_next_connect_as_addon(self, api):
        _register_addon(api)
        api._store.unregister_addon_identity(ADDON_EMAIL)
        ws, response = await _connect_as_addon(api)
        try:
            assert response["code"] == "addon_withdrawn"
        finally:
            await ws.close()

    async def test_a_withdrawn_addon_cannot_return_as_a_first_party_principal(self, api):
        """Withdrawal must not widen reach one reconnect later."""
        _register_addon(api)
        api._store.unregister_addon_identity(ADDON_EMAIL)
        # Same verified id_token, no `client_kind`: the exact escalation path.
        ws, response = await _connect_as_addon(api, declare=False)
        try:
            assert response["type"] == "auth_error"
            assert response["code"] == "addon_withdrawn"
            # Nothing was bound, so no unconfined request slips through either.
            follow_up = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert follow_up["type"] == "auth_error"

    async def test_a_withdrawn_addon_cannot_resume_its_old_session(self, api):
        _register_addon(api)
        ws, first = await _connect_as_addon(api)
        token = first["session_token"]
        await ws.close()
        api._store.unregister_addon_identity(ADDON_EMAIL)
        async with await _connect(api) as resumed:
            response = await _send_recv(resumed, {"type": "resume", "session_token": token})
        assert response["type"] == "auth_error"

    async def test_releasing_a_withdrawn_identity_restores_first_party_access(self, api):
        """The escalation is reachable only through a deliberate operator act."""
        _register_addon(api)
        api._store.unregister_addon_identity(ADDON_EMAIL)
        api._store.release_addon_identity(ADDON_EMAIL)
        ws, response = await _connect_as_addon(api, declare=False)
        try:
            assert response["principal"] == "user"
            admitted = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert admitted["type"] == "projects_list"

    async def test_re_registering_a_withdrawn_identity_binds_it_as_an_addon(self, api):
        _register_addon(api)
        api._store.unregister_addon_identity(ADDON_EMAIL)
        _register_addon(api)
        ws, response = await _connect_as_addon(api)
        try:
            assert response["principal"] == "addon"
            denied = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert denied["code"] == "not_authorized"

    async def test_resume_reclassifies_a_registered_identity(self, api):
        _register_addon(api)
        ws, first = await _connect_as_addon(api)
        token = first["session_token"]
        await ws.close()
        async with await _connect(api) as resumed:
            response = await _send_recv(resumed, {"type": "resume", "session_token": token})
        assert response["type"] == "auth_ok"
        assert response["principal"] == "addon"


class TestDenyByDefaultEnforcement:
    async def test_an_addon_with_no_grant_can_connect_but_do_nothing(self, api):
        _register_addon(api)
        ws, auth = await _connect_as_addon(api)
        try:
            assert auth["type"] == "auth_ok"
            for verb in ("list_projects", "list_pipelines", "list_available_packs"):
                response = await _send_recv(ws, {"type": verb})
                assert response["type"] == "error", verb
                assert response["code"] == "not_authorized", verb
                assert response["reason"] == "capability_not_granted", verb
        finally:
            await ws.close()

    async def test_denial_names_the_verb_capability_and_scope(self, api):
        _register_addon(api)
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert response["verb"] == "list_projects"
        assert response["capability"] == "read"
        assert response["scope"] == GLOBAL_SCOPE

    async def test_connection_lifecycle_verbs_stay_reachable_without_a_grant(self, api):
        _register_addon(api)
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "server.info"})
        finally:
            await ws.close()
        assert response["type"] != "error"

    async def test_an_unknown_verb_is_still_reported_as_unknown(self, api):
        _register_addon(api)
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "no_such_verb"})
        finally:
            await ws.close()
        assert response["type"] == "error"
        assert "Unknown message type" in response["message"]


class TestScopedEnforcement:
    async def test_a_global_read_grant_admits_a_global_listing(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert response["type"] == "projects_list"

    async def test_a_workspace_read_grant_admits_that_workspace(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, "proj-a")
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "list_pipelines", "project_id": "proj-a"})
        finally:
            await ws.close()
        # The project does not exist, so the handler ran and reported that --
        # which is precisely the evidence that authorization admitted the call.
        assert response["type"] == "error"
        assert response["message"] == "Project not found: proj-a"

    async def test_a_workspace_grant_does_not_reach_another_workspace(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, "proj-a")
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "list_pipelines", "project_id": "proj-b"})
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["scope"] == "proj-b"

    async def test_a_workspace_grant_does_not_reach_a_global_listing(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, "proj-a")
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"

    async def test_read_does_not_admit_a_trigger(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            response = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": "p1"})
        finally:
            await ws.close()
        assert response["code"] == "not_authorized"
        assert response["capability"] == "trigger"

    async def test_platform_governance_is_denied_even_with_every_grant(self, api):
        _register_addon(api)
        for capability in Capability:
            _grant(api, capability, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            for verb in ("allowlist_add", "audit_list", "admin_restart"):
                response = await _send_recv(ws, {"type": verb})
                assert response["code"] == "not_authorized", verb
                assert response["reason"] == "owner_only_verb", verb
        finally:
            await ws.close()


class TestRevocationKillSwitch:
    async def test_revocation_lands_on_the_next_request_of_the_same_connection(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            allowed = await _send_recv(ws, {"type": "list_projects"})
            assert allowed["type"] == "projects_list"

            api._store.revoke_all_addon_capabilities(ADDON_EMAIL)

            # Same connection, same session token, same request.
            denied = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert denied["code"] == "not_authorized"
        assert denied["reason"] == "capability_not_granted"

    async def test_narrowing_a_grant_lands_on_the_next_request(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            assert (await _send_recv(ws, {"type": "list_projects"}))["type"] == "projects_list"

            api._store.revoke_addon_capability(ADDON_EMAIL, Capability.READ, GLOBAL_SCOPE)
            api._store.grant_addon_capability(ADDON_EMAIL, Capability.READ, "proj-a")

            narrowed = await _send_recv(ws, {"type": "list_projects"})
            still_allowed = await _send_recv(ws, {"type": "list_pipelines", "project_id": "proj-a"})
        finally:
            await ws.close()
        assert narrowed["code"] == "not_authorized"
        assert still_allowed["message"] == "Project not found: proj-a"


class TestTokenCarriesIdentityOnly:
    async def test_the_session_record_holds_no_authorization_state(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, GLOBAL_SCOPE)
        ws, auth = await _connect_as_addon(api)
        try:
            session = api._session_store.get(auth["session_token"])
        finally:
            await ws.close()
        assert set(vars(session)) == {"token", "user_sub", "email"}

    async def test_the_token_is_opaque_and_encodes_no_scope(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, "proj-a")
        ws, auth = await _connect_as_addon(api)
        try:
            token = auth["session_token"]
        finally:
            await ws.close()
        for leak in ("read", "trigger", "write", "proj-a", GLOBAL_SCOPE):
            assert leak not in token

    async def test_changing_only_the_grant_store_changes_the_effective_access(self, api):
        _register_addon(api)
        ws, auth = await _connect_as_addon(api)
        try:
            token = auth["session_token"]
            denied = await _send_recv(ws, {"type": "list_projects"})
            assert denied["code"] == "not_authorized"

            _grant(api, Capability.READ, GLOBAL_SCOPE)

            allowed = await _send_recv(ws, {"type": "list_projects"})
            # The token is byte-identical across the flip; only the store moved.
            assert api._session_store.get(token).token == token
        finally:
            await ws.close()
        assert allowed["type"] == "projects_list"


class TestAuditTrail:
    def _addon_events(self, api) -> list:
        return [
            event
            for event in api._store.list_audit_events()
            if event.event_type.startswith("addon.")
        ]

    async def test_an_allowed_request_is_recorded_against_the_identity(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        events = self._addon_events(api)
        assert len(events) == 1
        event = events[0]
        assert event.event_type == "addon.request_allowed"
        assert event.caller_identity == ADDON_EMAIL
        assert event.client_kind == "addon"
        assert event.code == "list_projects"
        assert event.requested_resource == GLOBAL_SCOPE

    async def test_a_denied_request_is_recorded_with_the_target_workspace(self, api):
        _register_addon(api)
        ws, _ = await _connect_as_addon(api)
        try:
            await _send_recv(ws, {"type": "list_pipelines", "project_id": "proj-b"})
        finally:
            await ws.close()
        events = self._addon_events(api)
        assert len(events) == 1
        event = events[0]
        assert event.event_type == "addon.request_denied"
        assert event.caller_identity == ADDON_EMAIL
        assert event.code == "list_pipelines"
        assert event.requested_resource == "proj-b"
        # The decision code has its own column. `node_id` names a
        # pipeline node everywhere else it is produced and rendered, and no
        # pipeline node is involved in an authorization decision.
        assert event.reason == "capability_not_granted"
        assert event.node_id is None

    async def test_both_outcomes_appear_for_a_mixed_session(self, api):
        _register_addon(api)
        _grant(api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            await _send_recv(ws, {"type": "list_projects"})
            await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": "p1"})
        finally:
            await ws.close()
        outcomes = [event.event_type for event in self._addon_events(api)]
        assert set(outcomes) == {"addon.request_allowed", "addon.request_denied"}

    async def test_first_party_requests_produce_no_addon_events(self, api):
        ws = await _connect_as_user(api)
        try:
            await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        assert self._addon_events(api) == []


class TestFirstPartyParity:
    async def test_every_dispatchable_verb_is_classified(self, api):
        # A verb added to the public API without a classification would otherwise
        # be reachable by an add-on with no grant covering it.
        classified = frozenset(VERB_CAPABILITIES) | UNSCOPED_VERBS | OWNER_ONLY_VERBS
        unclassified = frozenset(api._handlers) - classified
        assert unclassified == frozenset()

    async def test_the_addon_surface_is_a_subset_of_the_first_party_surface(self, api):
        # Everything an add-on can be granted is a verb the first-party client
        # already reaches through the same table -- there is no add-on-only verb.
        assert frozenset(VERB_CAPABILITIES) <= frozenset(api._handlers)

    async def test_no_classified_verb_is_missing_from_the_dispatch_table(self, api):
        # The reverse direction: a classification with no handler behind it would
        # be a grant an owner can express that means nothing.
        dispatchable = frozenset(api._handlers) | UNSCOPED_VERBS
        stale = (frozenset(VERB_CAPABILITIES) | OWNER_ONLY_VERBS) - dispatchable
        assert stale == frozenset()

    async def test_every_dispatchable_verb_carries_a_stability_classification(self, api):
        # A verb reachable through the dispatch table without a public-versus-
        # internal classification would enter the published surface unlabelled.
        unclassified = frozenset(api._handlers) - frozenset(VERB_STABILITY)
        assert unclassified == frozenset()

    async def test_no_stability_classification_is_stale(self, api):
        # The reverse direction: a stability entry with no handler behind it
        # would publish a verb the server cannot dispatch.
        stale = frozenset(VERB_STABILITY) - frozenset(api._handlers)
        assert stale == frozenset()

    async def test_enforcement_runs_on_the_shared_dispatch_table(self, api):
        # A fully granted add-on and a first-party client resolve the identical
        # handler object for the same verb; the only difference is the check the
        # add-on passes on the way in.
        _register_addon(api)
        for capability in Capability:
            _grant(api, capability, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(api)
        try:
            addon_response = await _send_recv(ws, {"type": "list_projects"})
        finally:
            await ws.close()
        user_ws = await _connect_as_user(api)
        try:
            user_response = await _send_recv(user_ws, {"type": "list_projects"})
        finally:
            await user_ws.close()
        assert addon_response["type"] == user_response["type"] == "projects_list"
