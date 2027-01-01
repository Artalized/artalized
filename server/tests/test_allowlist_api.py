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

"""Server-side coverage for the allowlist WebSocket handlers.

Each test wires a fresh ``WebSocketAPI`` against the per-test SQLite store and
exchanges authenticated WebSocket messages. Loopback connections are owners by
construction; the owner-gate tests flip the ``_is_localhost_connection`` seam so
the connection is treated as a non-owner remote caller.
"""

import json
from pathlib import Path

import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore
from tests.remote_callers import treat_as_remote_accounts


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


def _make_session_store(tmp_path: Path) -> SessionStore:
    store = SessionStore(tmp_path / "sessions.db")
    store.open()
    return store


async def _build_api(tmp_path: Path) -> WebSocketAPI:
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    project_registry = ProjectRegistry(store)
    run_monitor = RunMonitorStore(db_path=tmp_path / "state.db")
    api = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        _NoopDeployer(),
        run_monitor,
        artalized_root=tmp_path,
        verifier=_FakeVerifier(),
        session_store=_make_session_store(tmp_path),
    )
    await api.start(host="127.0.0.1", port=0)
    return api


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_authenticated(api: WebSocketAPI):
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert response["type"] == "auth_ok", f"auth failed: {response}"
    return ws


class TestAllowlistAddListRemove:
    async def test_add_persists_read_only_and_lists(self, tmp_path) -> None:
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                added = await _send_recv(
                    ws,
                    {"type": "allowlist_add", "project_id": "p1", "email": "a@x.com"},
                )
                listing = await _send_recv(ws, {"type": "list_allowlist", "project_id": "p1"})
        finally:
            await api.stop()
        assert added == {"type": "allowlist_added", "project_id": "p1", "email": "a@x.com"}
        assert listing["type"] == "allowlist"
        assert listing["entries"][0]["email"] == "a@x.com"
        assert listing["entries"][0]["access"] == "read-only"

    async def test_remove_is_idempotent(self, tmp_path) -> None:
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                await _send_recv(
                    ws,
                    {"type": "allowlist_add", "project_id": "p1", "email": "a@x.com"},
                )
                removed = await _send_recv(
                    ws,
                    {"type": "allowlist_remove", "project_id": "p1", "email": "a@x.com"},
                )
                listing = await _send_recv(ws, {"type": "list_allowlist", "project_id": "p1"})
        finally:
            await api.stop()
        assert removed["type"] == "allowlist_removed"
        assert listing["entries"] == []

    async def test_add_missing_email_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "allowlist_add", "project_id": "p1"})
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["field"] == "email"


class TestAllowlistSetAccess:
    async def test_set_access_updates_field(self, tmp_path) -> None:
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                await _send_recv(
                    ws,
                    {"type": "allowlist_add", "project_id": "p1", "email": "a@x.com"},
                )
                response = await _send_recv(
                    ws,
                    {
                        "type": "allowlist_set_access",
                        "project_id": "p1",
                        "email": "a@x.com",
                        "access": "read-write",
                    },
                )
                listing = await _send_recv(ws, {"type": "list_allowlist", "project_id": "p1"})
        finally:
            await api.stop()
        assert response == {
            "type": "allowlist_access_set",
            "project_id": "p1",
            "email": "a@x.com",
            "access": "read-write",
        }
        assert listing["entries"][0]["access"] == "read-write"

    async def test_set_access_missing_entry_returns_not_in_allowlist(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(
                    ws,
                    {
                        "type": "allowlist_set_access",
                        "project_id": "p1",
                        "email": "ghost@x.com",
                        "access": "read-write",
                    },
                )
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_in_allowlist"
        assert response["field"] == "email"

    async def test_set_access_invalid_value_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                await _send_recv(
                    ws,
                    {"type": "allowlist_add", "project_id": "p1", "email": "a@x.com"},
                )
                response = await _send_recv(
                    ws,
                    {
                        "type": "allowlist_set_access",
                        "project_id": "p1",
                        "email": "a@x.com",
                        "access": "rw",
                    },
                )
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "invalid_access_value"
        assert response["field"] == "access"


class TestAllowlistOwnerGate:
    async def test_non_owner_mutations_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path)
        # Treat the loopback test connection as a remote, non-owner caller:
        # no owner_subject is configured, so the remote caller is never the owner.
        treat_as_remote_accounts(api, "user@example.com")
        try:
            async with await _connect_authenticated(api) as ws:
                add = await _send_recv(
                    ws,
                    {"type": "allowlist_add", "project_id": "p1", "email": "a@x.com"},
                )
                remove = await _send_recv(
                    ws,
                    {"type": "allowlist_remove", "project_id": "p1", "email": "a@x.com"},
                )
                set_access = await _send_recv(
                    ws,
                    {
                        "type": "allowlist_set_access",
                        "project_id": "p1",
                        "email": "a@x.com",
                        "access": "read-write",
                    },
                )
        finally:
            await api.stop()
        for response in (add, remove, set_access):
            assert response["type"] == "error"
            assert response["code"] == "not_authorized"
