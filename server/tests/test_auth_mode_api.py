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

"""Server-side coverage for auth-mode reporting, runtime-change refusal, and the
startup audit event.

Each test wires a fresh ``WebSocketAPI`` against the per-test SQLite store
provided by ``tmp_path``, then exchanges messages over the WebSocket. The
auth-mode handlers are authenticated, so the client completes the standard auth
handshake first.
"""

import json
import os
import time
from pathlib import Path

import websockets

from artalized_pipeline.entry_plan import STATE_PROBE_TIMEOUT_SECONDS
from artalized_server.api import PACK_CAPABILITY_API_VERSION, WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.auth_mode import AuthMode
from artalized_server.core import Server
from artalized_server.projects import ProjectRegistry
from artalized_server.public_api import PUBLIC_API_VERSION
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore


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

    def install_packs(
        self, path: Path, pack_names: list[str]
    ) -> list[str]:  # pragma: no cover - unused
        return []


def _make_session_store(tmp_path: Path) -> SessionStore:
    store = SessionStore(tmp_path / "sessions.db")
    store.open()
    return store


async def _build_api(
    tmp_path: Path, *, auth_mode: AuthMode | None = None, tunnel_state=None
) -> WebSocketAPI:
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    project_registry = ProjectRegistry(store)
    run_monitor = RunMonitorStore(db_path=tmp_path / "state.db")
    kwargs = {} if auth_mode is None else {"auth_mode": auth_mode}
    if tunnel_state is not None:
        kwargs["tunnel_state"] = tunnel_state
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


class TestServerInfoReportsTunnel:
    async def test_tunnel_state_is_read_live_per_request(self, tmp_path) -> None:
        from artalized_server.tunnel import TunnelState, TunnelStatus

        current = {"state": TunnelState(TunnelStatus.UP, "wss://x.example")}
        api = await _build_api(tmp_path, tunnel_state=lambda: current["state"])
        try:
            async with await _connect_authenticated(api) as ws:
                up = await _send_recv(ws, {"type": "server.info"})
                current["state"] = TunnelState(TunnelStatus.DOWN, None)
                down = await _send_recv(ws, {"type": "server.info"})
        finally:
            await api.stop()
        assert (up["tunnel_status"], up["tunnel_url"]) == ("up", "wss://x.example")
        assert (down["tunnel_status"], down["tunnel_url"]) == ("down", None)


def _without_process_identity(response: dict) -> dict:
    """The reply minus the per-process fields, which are asserted on their own below."""
    return {k: v for k, v in response.items() if k not in ("server_pid", "server_started_at")}


class TestServerInfoReportsProcessIdentity:
    async def test_reports_the_answering_pid_and_a_start_time_not_in_the_future(
        self, tmp_path
    ) -> None:
        before = time.time()
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "server.info"})
        finally:
            await api.stop()
        assert response["server_pid"] == os.getpid()
        assert before <= response["server_started_at"] <= time.time()

    async def test_a_new_server_reports_a_later_start_time(self, tmp_path) -> None:
        (tmp_path / "first").mkdir()
        (tmp_path / "second").mkdir()
        first = await _build_api(tmp_path / "first")
        second = await _build_api(tmp_path / "second")
        try:
            async with await _connect_authenticated(first) as ws:
                first_info = await _send_recv(ws, {"type": "server.info"})
            async with await _connect_authenticated(second) as ws:
                second_info = await _send_recv(ws, {"type": "server.info"})
        finally:
            await first.stop()
            await second.stop()
        assert second_info["server_started_at"] >= first_info["server_started_at"]


class TestServerInfoReportsAuthMode:
    async def test_reports_configured_mode(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "server.info"})
        finally:
            await api.stop()
        assert _without_process_identity(response) == {
            "type": "server.info",
            "public_api_version": PUBLIC_API_VERSION,
            "auth_mode": "api-key",
            "registration_policy": "owner-only",
            "no_auth": False,
            "dev_identities": False,
            "remote_access": False,
            "tunnel_status": "disabled",
            "tunnel_url": None,
            "pack_capability_api_version": PACK_CAPABILITY_API_VERSION,
            "state_probe_timeout_seconds": STATE_PROBE_TIMEOUT_SECONDS,
        }

    async def test_reports_default_mode_when_unset(self, tmp_path) -> None:
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "server.info"})
        finally:
            await api.stop()
        assert _without_process_identity(response) == {
            "type": "server.info",
            "public_api_version": PUBLIC_API_VERSION,
            "auth_mode": "oauth-personal",
            "registration_policy": "owner-only",
            "no_auth": False,
            "dev_identities": False,
            "remote_access": False,
            "tunnel_status": "disabled",
            "tunnel_url": None,
            "pack_capability_api_version": PACK_CAPABILITY_API_VERSION,
            "state_probe_timeout_seconds": STATE_PROBE_TIMEOUT_SECONDS,
        }


class TestAuthModeSetRejected:
    async def test_runtime_change_returns_structured_error(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "auth_mode.set", "auth_mode": "api-key"})
                # The mode reported afterwards must be unchanged.
                info = await _send_recv(ws, {"type": "server.info"})
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "restart_required"
        assert "restart" in response["message"].lower()
        assert info["auth_mode"] == "oauth-personal"


class TestStartupAuditEvent:
    async def test_start_records_auth_mode_audit_event(self, tmp_path) -> None:
        server = Server(
            db_path=tmp_path / "state.db",
            host="127.0.0.1",
            port=0,
            pipeline_fn=lambda pid, ws, cfg: None,
            artalized_root=tmp_path,
            verifier=_FakeVerifier(),
            session_store=_make_session_store(tmp_path),
            auth_mode=AuthMode.API_KEY,
        )
        await server.start()
        try:
            events = server._store.list_audit_events("auth_mode.startup")
        finally:
            await server.stop()
        assert len(events) == 1
        event = events[0]
        assert event.event_type == "auth_mode.startup"
        assert event.code == "api-key"
        assert event.client_kind == "server"
        assert event.caller_identity is None
