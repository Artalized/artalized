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

"""Coverage for the owner-only per-pack sandbox capability grant verbs
(REQ-SECURITY-004): ``pack_grant_add``, ``pack_grant_revoke``, ``list_pack_grants``.

Mirrors ``test_addon_admin_api.py::TestAddonGrantVerbs`` -- same connect/send/
assert shape -- but the grant subject is a pack, not a connected add-on
identity, so there is no registration prerequisite before a grant can be made.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.pack_capability_grants import GITHUB_SESSION_CAPABILITY
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import PackSandboxCapability
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore
from tests.remote_callers import treat_as_remote_accounts

PACK = "artalized/branch-atlas"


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


class TestPackGrantVerbs:
    async def test_grant_then_list(self, api):
        async with await _connect_authenticated(api) as ws:
            granted = await _send_recv(
                ws,
                {"type": "pack_grant_add", "capability": "oauth_session", "pack": PACK},
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants"})
        assert granted["type"] == "pack_grant_added"
        assert granted["pack"] == PACK
        assert listed["grants"] == [
            {"pack": PACK, "capability": "oauth_session", "granted_at": granted["granted_at"]}
        ]

    async def test_omitting_pack_grants_unqualified(self, api):
        async with await _connect_authenticated(api) as ws:
            granted = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "oauth_session"}
            )
        assert granted["pack"] is None

    async def test_a_named_pack_grant_does_not_leak_to_another_pack(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "pack_grant_add", "capability": "oauth_session", "pack": PACK},
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants", "pack": "artalized/other"})
        assert listed["grants"] == []

    async def test_an_unknown_capability_is_refused(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "admin", "pack": PACK}
            )
        assert response["type"] == "error"
        assert response["code"] == "invalid_capability_value"

    async def test_an_invalid_pack_value_is_refused(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "oauth_session", "pack": ""}
            )
        assert response["type"] == "error"
        assert response["code"] == "invalid_pack_value"

    async def test_revoking_one_grant_leaves_others(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "pack_grant_add", "capability": "oauth_session", "pack": PACK},
            )
            await _send_recv(ws, {"type": "pack_grant_add", "capability": "oauth_session"})
            revoked = await _send_recv(
                ws,
                {
                    "type": "pack_grant_revoke",
                    "capability": "oauth_session",
                    "pack": PACK,
                },
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants"})
        assert revoked["type"] == "pack_grant_revoked"
        assert revoked["revoked"] == 1
        assert [g["pack"] for g in listed["grants"]] == [None]

    async def test_revoking_an_absent_grant_is_reported(self, api):
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws,
                {
                    "type": "pack_grant_revoke",
                    "capability": "oauth_session",
                    "pack": PACK,
                },
            )
        assert response["type"] == "error"
        assert response["code"] == "grant_not_found"

    async def test_list_grants_filters_to_one_pack(self, api):
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "pack_grant_add", "capability": "oauth_session", "pack": PACK},
            )
            await _send_recv(
                ws,
                {
                    "type": "pack_grant_add",
                    "capability": "oauth_session",
                    "pack": "artalized/other",
                },
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants", "pack": PACK})
        assert [g["pack"] for g in listed["grants"]] == [PACK]


class TestRepositoriesGrantVerbs:
    async def test_owner_grants_and_revokes_repositories_for_one_pack(self, api):
        async with await _connect_authenticated(api) as ws:
            granted = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "repositories", "pack": PACK}
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants"})
            revoked = await _send_recv(
                ws,
                {"type": "pack_grant_revoke", "capability": "repositories", "pack": PACK},
            )
            after = await _send_recv(ws, {"type": "list_pack_grants"})
        assert granted["type"] == "pack_grant_added"
        assert granted["capability"] == "repositories"
        assert listed["grants"] == [
            {"pack": PACK, "capability": "repositories", "granted_at": granted["granted_at"]}
        ]
        assert revoked["type"] == "pack_grant_revoked"
        assert revoked["revoked"] == 1
        assert after["grants"] == []


class TestGitSigningGrantVerbs:
    async def test_owner_grants_and_lists_git_signing(self, api):
        async with await _connect_authenticated(api) as ws:
            granted = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "git_signing", "pack": PACK}
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants"})
        assert granted["type"] == "pack_grant_added"
        assert granted["capability"] == "git_signing"
        assert listed["grants"] == [
            {"pack": PACK, "capability": "git_signing", "granted_at": granted["granted_at"]}
        ]

    async def test_fresh_store_holds_no_git_signing_grant(self, api):
        async with await _connect_authenticated(api) as ws:
            listed = await _send_recv(ws, {"type": "list_pack_grants"})
        assert listed["grants"] == []

    async def test_non_owner_is_refused_and_nothing_is_stored(self, api):
        treat_as_remote_accounts(api, "user@example.com")
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "git_signing", "pack": PACK}
            )
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert api._store.list_pack_capability_grants() == []


class TestGithubSessionGrantVerbs:
    def test_server_vocabulary_equals_the_engine_constant(self):
        assert PackSandboxCapability.GITHUB_SESSION.value == GITHUB_SESSION_CAPABILITY

    async def test_owner_grants_and_lists_github_session(self, api):
        async with await _connect_authenticated(api) as ws:
            granted = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "github_session", "pack": PACK}
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants"})
        assert granted["type"] == "pack_grant_added"
        assert granted["capability"] == "github_session"
        assert listed["grants"] == [
            {"pack": PACK, "capability": "github_session", "granted_at": granted["granted_at"]}
        ]

    async def test_fresh_store_holds_no_github_session_grant(self, api):
        assert not api._store.pack_holds_capability(PACK, PackSandboxCapability.GITHUB_SESSION)


class TestPackGrantOwnerGate:
    async def test_every_pack_grant_verb_requires_the_owner(self, api):
        treat_as_remote_accounts(api, "user@example.com")
        messages = [
            {"type": "pack_grant_add", "capability": "oauth_session", "pack": PACK},
            {"type": "pack_grant_revoke", "capability": "oauth_session", "pack": PACK},
            {"type": "list_pack_grants"},
        ]
        responses = []
        async with await _connect_authenticated(api) as ws:
            for message in messages:
                responses.append(await _send_recv(ws, message))
        for message, response in zip(messages, responses):
            assert response["type"] == "error", message["type"]
            assert response["code"] == "not_authorized", message["type"]

    async def test_a_refused_grant_mutates_nothing(self, api):
        treat_as_remote_accounts(api, "user@example.com")
        async with await _connect_authenticated(api) as ws:
            await _send_recv(
                ws,
                {"type": "pack_grant_add", "capability": "oauth_session", "pack": PACK},
            )
        assert api._store.list_pack_capability_grants() == []
