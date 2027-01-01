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

"""Server-side coverage for the workspace multi-user-write toggle handlers."""

import json
from pathlib import Path

import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.auth_mode import AuthMode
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


async def _build_api(tmp_path: Path, *, auth_mode: AuthMode | None = None) -> WebSocketAPI:
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    project_registry = ProjectRegistry(store)
    run_monitor = RunMonitorStore(db_path=tmp_path / "state.db")
    kwargs = {} if auth_mode is None else {"auth_mode": auth_mode}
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
        **kwargs,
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


class TestMultiUserWriteSet:
    async def test_api_key_enable_no_warning_and_persists(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        try:
            async with await _connect_authenticated(api) as ws:
                set_ok = await _send_recv(
                    ws, {"type": "workspace_multi_user_write_set", "enabled": True}
                )
                status = await _send_recv(ws, {"type": "workspace_multi_user_write_status"})
        finally:
            await api.stop()
        assert set_ok == {
            "type": "workspace_multi_user_write_set_ok",
            "enabled": True,
            "active_mode": "api-key",
            "warning": None,
        }
        assert status["enabled"] is True
        assert status["effective"] is True

    async def test_oauth_enable_warns_but_persists(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        try:
            async with await _connect_authenticated(api) as ws:
                set_ok = await _send_recv(
                    ws, {"type": "workspace_multi_user_write_set", "enabled": True}
                )
                status = await _send_recv(ws, {"type": "workspace_multi_user_write_status"})
        finally:
            await api.stop()
        assert set_ok["type"] == "workspace_multi_user_write_set_ok"
        assert set_ok["enabled"] is True
        assert set_ok["active_mode"] == "oauth-personal"
        assert set_ok["warning"] is not None
        assert "oauth-personal" in set_ok["warning"]
        # Persisted regardless of mode, but never effective in oauth-personal.
        assert status["enabled"] is True
        assert status["effective"] is False

    async def test_missing_enabled_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "workspace_multi_user_write_set"})
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["field"] == "enabled"


class TestMultiUserWriteStatus:
    async def test_default_is_disabled_and_not_effective(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        try:
            async with await _connect_authenticated(api) as ws:
                status = await _send_recv(ws, {"type": "workspace_multi_user_write_status"})
        finally:
            await api.stop()
        assert status == {
            "type": "workspace_multi_user_write",
            "enabled": False,
            "active_mode": "api-key",
            "effective": False,
        }


class TestMultiUserWriteOwnerGate:
    async def test_non_owner_set_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        treat_as_remote_accounts(api, "user@example.com")
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(
                    ws, {"type": "workspace_multi_user_write_set", "enabled": True}
                )
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
