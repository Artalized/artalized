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

"""Coverage for the owner-only add-on registry and grant administration verbs.

Loopback connections are owners by construction; the owner-gate tests flip the
``_is_localhost_connection`` seam so the connection is treated as a non-owner
remote caller, mirroring the allowlist handler tests.
"""

import json
import re
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import GLOBAL_SCOPE
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore
from tests.remote_callers import treat_as_remote_accounts

ADDON = "atlas@addons.example"

WIRE_REFERENCE_PATH = (
    Path(__file__).resolve().parent.parent.parent / "doc" / "server-websocket-api.md"
)


def _documented_addon_registered_fields() -> set[str]:
    """Top-level field names of the documented ``addon_registered`` envelope.

    The fenced block holds a ``// Request`` and a ``// Response`` example in one
    annotated (non-JSON) listing, so the response half is sliced out by its
    comment marker and its top-level keys read off by indentation.
    """
    document = WIRE_REFERENCE_PATH.read_text(encoding="utf-8")
    sections = document.split("\n### addon_register\n")
    assert len(sections) == 2, f"expected one addon_register section in {WIRE_REFERENCE_PATH}"
    response = sections[1].split("// Response", 1)[1].split("```", 1)[0]
    fields = set(re.findall(r'^  "([a-z_]+)":', response, re.MULTILINE))
    assert fields, f"no addon_registered response envelope found in {WIRE_REFERENCE_PATH}"
    return fields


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
        return []


async def _build_api(tmp_path: Path) -> WebSocketAPI:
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
    return api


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
async def api(tmp_path):
    api = await _build_api(tmp_path)
    yield api
    await api.stop()


class TestAddonRegistryVerbs:
    async def test_register_then_list(self, api):
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "label": "Branch Atlas"},
            )
            listed = await _send_recv(ws, {"type": "list_addons"})
        assert registered["type"] == "addon_registered"
        assert registered["identity"] == ADDON
        assert registered["label"] == "Branch Atlas"
        assert listed["addons"] == [
            {
                "identity": ADDON,
                "label": "Branch Atlas",
                "added_at": registered["added_at"],
                "withdrawn_at": None,
                "manifest": None,
                "publisher": {"status": "unsigned"},
            }
        ]

    async def test_label_defaults_to_the_identity(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
        assert response["label"] == ADDON

    async def test_register_requires_an_identity(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(ws, {"type": "addon_register"})
        assert response["code"] == "missing_field"
        assert response["field"] == "identity"

    async def test_unregister_withdraws_the_identity_without_deleting_it(self, api):
        """The row survives withdrawal so the identity stays known."""
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            removed = await _send_recv(ws, {"type": "addon_unregister", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addons"})
        assert removed["type"] == "addon_unregistered"
        assert [entry["identity"] for entry in listed["addons"]] == [ADDON]
        assert listed["addons"][0]["withdrawn_at"] is not None

    async def test_releasing_a_withdrawn_identity_removes_it_entirely(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            await _send_recv(ws, {"type": "addon_unregister", "identity": ADDON})
            released = await _send_recv(ws, {"type": "addon_release", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addons"})
        assert released["type"] == "addon_released"
        assert listed["addons"] == []

    async def test_releasing_an_active_addon_is_refused(self, api):
        """Withdrawal must precede release, so release can never widen reach."""
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            response = await _send_recv(ws, {"type": "addon_release", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addons"})
        assert response["code"] == "addon_not_withdrawn"
        assert [entry["identity"] for entry in listed["addons"]] == [ADDON]

    async def test_releasing_an_unknown_identity_is_reported(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws, {"type": "addon_release", "identity": "ghost@example.com"}
            )
        assert response["code"] == "addon_not_registered"

    async def test_re_registering_a_withdrawn_identity_re_admits_it(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            await _send_recv(ws, {"type": "addon_unregister", "identity": ADDON})
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addons"})
            grants = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
        assert listed["addons"][0]["withdrawn_at"] is None
        # Re-admission restores membership, never the grants withdrawal dropped.
        assert grants["grants"] == []

    async def test_unregistering_an_unknown_identity_is_reported(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws, {"type": "addon_unregister", "identity": "ghost@example.com"}
            )
        assert response["code"] == "addon_not_registered"

    async def test_runtime_administration_needs_no_restart(self, api):
        # Admitting and withdrawing an add-on is a data operation on the live
        # server: the same connection observes both states.
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            after_add = await _send_recv(ws, {"type": "list_addons"})
            await _send_recv(ws, {"type": "addon_unregister", "identity": ADDON})
            after_remove = await _send_recv(ws, {"type": "list_addons"})
        assert after_add["addons"][0]["withdrawn_at"] is None
        assert after_remove["addons"][0]["withdrawn_at"] is not None


class TestAddonGrantVerbs:
    async def test_grant_then_list(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            granted = await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": "proj-a",
                },
            )
            listed = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
        assert granted["type"] == "addon_grant_added"
        assert listed["grants"] == [
            {
                "capability": "read",
                "scope": "proj-a",
                "pack": None,
                "granted_at": granted["granted_at"],
            }
        ]

    async def test_grant_with_a_pack_qualifier_then_list_echoes_it(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            granted = await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "trigger",
                    "scope": "proj-a",
                    "pack": "artalized/demo",
                },
            )
            listed = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
        assert granted["type"] == "addon_grant_added"
        assert granted["pack"] == "artalized/demo"
        assert listed["grants"] == [
            {
                "capability": "trigger",
                "scope": "proj-a",
                "pack": "artalized/demo",
                "granted_at": granted["granted_at"],
            }
        ]

    async def test_a_new_addon_holds_no_grants(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
        assert listed["grants"] == []

    async def test_granting_to_an_unregistered_identity_is_refused(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": "ghost@example.com",
                    "capability": "read",
                    "scope": GLOBAL_SCOPE,
                },
            )
        assert response["code"] == "addon_not_registered"

    async def test_an_unknown_capability_is_refused(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            response = await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "admin",
                    "scope": GLOBAL_SCOPE,
                },
            )
        assert response["code"] == "invalid_capability_value"
        assert response["field"] == "capability"

    async def test_a_missing_scope_is_refused(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            response = await _send_recv(
                ws,
                {"type": "addon_grant_add", "identity": ADDON, "capability": "read"},
            )
        assert response["code"] == "missing_field"
        assert response["field"] == "scope"

    async def test_revoking_one_grant_leaves_the_others(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            for scope in ("proj-a", "proj-b"):
                await _send_recv(
                    ws,
                    {
                        "type": "addon_grant_add",
                        "identity": ADDON,
                        "capability": "read",
                        "scope": scope,
                    },
                )
            revoked = await _send_recv(
                ws,
                {
                    "type": "addon_grant_revoke",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": "proj-a",
                },
            )
            listed = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
        assert revoked["revoked"] == 1
        assert [grant["scope"] for grant in listed["grants"]] == ["proj-b"]

    async def test_revoking_an_absent_grant_is_reported(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            response = await _send_recv(
                ws,
                {
                    "type": "addon_grant_revoke",
                    "identity": ADDON,
                    "capability": "write",
                    "scope": "proj-a",
                },
            )
        assert response["code"] == "grant_not_found"

    async def test_omitting_capability_and_scope_revokes_everything(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            for capability in ("read", "trigger", "write"):
                await _send_recv(
                    ws,
                    {
                        "type": "addon_grant_add",
                        "identity": ADDON,
                        "capability": capability,
                        "scope": GLOBAL_SCOPE,
                    },
                )
            revoked = await _send_recv(ws, {"type": "addon_grant_revoke", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
        assert revoked["revoked"] == 3
        assert listed["grants"] == []

    async def test_the_kill_switch_leaves_the_identity_registered(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": GLOBAL_SCOPE,
                },
            )
            await _send_recv(ws, {"type": "addon_grant_revoke", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addons"})
        assert [entry["identity"] for entry in listed["addons"]] == [ADDON]

    async def test_unregistering_drops_the_grants_too(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
            await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": GLOBAL_SCOPE,
                },
            )
            await _send_recv(ws, {"type": "addon_unregister", "identity": ADDON})
            listed = await _send_recv(ws, {"type": "list_addon_grants", "identity": ADDON})
            granting = await _send_recv(
                ws,
                {
                    "type": "addon_grant_add",
                    "identity": ADDON,
                    "capability": "read",
                    "scope": GLOBAL_SCOPE,
                },
            )
        assert listed["grants"] == []
        # A withdrawn identity cannot be re-armed without being re-admitted.
        assert granting["code"] == "addon_not_registered"


class TestAddonAdminOwnerGate:
    async def test_every_admin_verb_requires_the_owner(self, api):
        treat_as_remote_accounts(api, "user@example.com")
        messages = [
            {"type": "addon_register", "identity": ADDON},
            {"type": "addon_unregister", "identity": ADDON},
            {"type": "addon_release", "identity": ADDON},
            {"type": "list_addons"},
            {
                "type": "addon_grant_add",
                "identity": ADDON,
                "capability": "read",
                "scope": GLOBAL_SCOPE,
            },
            {"type": "addon_grant_revoke", "identity": ADDON},
            {"type": "list_addon_grants", "identity": ADDON},
            {"type": "list_addon_pack_dependencies", "identity": ADDON},
            {"type": "pack_grant_add", "capability": "oauth_session"},
            {"type": "pack_grant_revoke", "capability": "oauth_session"},
            {"type": "list_pack_grants"},
        ]
        responses = []
        async with await _connect_authenticated(api) as ws:
            for message in messages:
                responses.append(await _send_recv(ws, message))
        for message, response in zip(messages, responses):
            assert response["type"] == "error", message["type"]
            assert response["code"] == "not_authorized", message["type"]

    async def test_a_refused_call_mutates_nothing(self, api):
        treat_as_remote_accounts(api, "user@example.com")
        async with await _connect_authenticated(api) as ws:
            await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
        assert api._store.list_addon_identities() == []


class TestTheDocumentedRegistrationEnvelope:
    """The wire reference is checked against the handler, not maintained by hand.

    ``doc/server-websocket-api.md`` is the envelope reference an add-on author
    reads instead of the server's source, and the developer guide points at it
    for the fields a connection profile is assembled from. A field the handler
    sends but the document omits is undocumented surface; a field the document
    promises but the handler never sends is a promise nothing keeps.
    """

    async def test_the_documented_response_fields_match_the_reply(self, api):
        async with await _connect_authenticated(api) as ws:
            registered = await _send_recv(
                ws,
                {"type": "addon_register", "identity": ADDON, "label": "Branch Atlas"},
            )
        assert _documented_addon_registered_fields() == set(registered)
