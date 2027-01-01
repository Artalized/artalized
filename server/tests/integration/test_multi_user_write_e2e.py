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

"""Integration coverage for mode-gated multi-user write enforcement.

These tests exercise the single server-side enforcement point across the full
auth-mode / toggle / access-level matrix. The same ``_authorize_agent_thread_write``
gate guards both agent-thread mutations — prompt authoring
(``hitl.respond.message`` → ``_handle_hitl_respond_message``) and the finalising
accept that resolves a turn and resumes the pipeline (``hitl.respond.accept`` →
``_handle_hitl_respond_accept``). Each test stands up a real ``WebSocketAPI`` over
a loopback transport and drives it with WebSocket messages, asserting whether a
non-owner can mutate the agent thread.

Two matrices are covered:

* AC-005 — the four mode/toggle cells.
* AC-010 — the access-level cells layered on top, plus the oauth-personal mode
  gate that ignores the toggle.

The owner / non-owner distinction is controlled with the
``_is_localhost_connection`` seam: a loopback connection is the owner by
construction, so non-owner cells flip the seam to ``False`` and rely on the
configured ``owner_subject`` (or its absence) to decide ownership.
"""

import json
import sqlite3
from pathlib import Path

import websockets

from artalized_server.access import AccessLevel
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.auth_mode import AuthMode
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.state import HitLItem, HitLStatus, PipelineRecord, Project
from artalized_server.store import SQLiteStateStore
from tests.remote_callers import treat_as_remote_accounts

_OWNER_SUBJECT = "owner-sub"
_OWNER_EMAIL = "owner@example.com"
_PARTICIPANT_SUBJECT = "participant-sub"
_PARTICIPANT_EMAIL = "participant@example.com"
_WORKSPACE = "/workspace/demo"
_RUN_ID = "run-1"
_NODE_RUN_ID = "node-run-1"


class _OwnerVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "owner":
            return VerifiedIdentity(user_sub=_OWNER_SUBJECT, email=_OWNER_EMAIL)
        if id_token == "participant":
            return VerifiedIdentity(user_sub=_PARTICIPANT_SUBJECT, email=_PARTICIPANT_EMAIL)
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


def _record_asking_run(db_path: Path, pipeline_id: str) -> None:
    """Record the run and the node run that ask the question."""
    connection = sqlite3.connect(db_path)
    connection.execute("PRAGMA foreign_keys = OFF")
    connection.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, ?, 'branch', 1, 'manual', 'snapshot', 'running', '2026-01-01T00:00:00Z')",
        (_RUN_ID, pipeline_id),
    )
    connection.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES (?, ?, 'ask', 'hitl_needed', '2026-01-01T00:00:01Z')",
        (_NODE_RUN_ID, _RUN_ID),
    )
    connection.commit()
    connection.close()


async def _build_api(tmp_path: Path, *, auth_mode: AuthMode) -> WebSocketAPI:
    """Build an API with a project, pipeline, and a pending HITL turn in place."""
    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()

    # A project owned by _OWNER_SUBJECT and a pipeline in the same workspace,
    # so the enforcement chain pipeline → workspace_path → project resolves.
    pipeline = PipelineRecord.new(_WORKSPACE, ".artalized/pipelines/dev.yaml")
    store.save_pipeline(pipeline)
    project = Project.new("demo", _WORKSPACE, owner_id=_OWNER_SUBJECT)
    store.save_project(project)

    # A pending HITL turn the human authors a mid-dialogue reply to.
    item = HitLItem.new(
        pipeline_id=pipeline.id,
        content="What is your name?",
        run_id=_RUN_ID,
        node_run_id=_NODE_RUN_ID,
        node_label="ask",
        turn_index=0,
    )
    store.save_hitl_item(item)

    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    project_registry = ProjectRegistry(store)
    run_monitor = RunMonitorStore(db_path=db_path)
    _record_asking_run(db_path, pipeline.id)
    api = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        _NoopDeployer(),
        run_monitor,
        artalized_root=tmp_path,
        verifier=_OwnerVerifier(),
        session_store=_make_session_store(tmp_path),
        owner_subject=_OWNER_SUBJECT,
        auth_mode=auth_mode,
    )
    api._project_id = project.id
    await api.start(host="127.0.0.1", port=0)
    return api


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect(api: WebSocketAPI, id_token: str):
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    response = await _send_recv(ws, {"type": "auth", "id_token": id_token})
    assert response["type"] == "auth_ok", f"auth failed: {response}"
    return ws


async def _author_prompt(ws) -> dict:
    return await _send_recv(
        ws,
        {
            "type": "hitl.respond.message",
            "run_id": _RUN_ID,
            "node_run_id": _NODE_RUN_ID,
            "response": "Alice",
            "turn_index": 0,
        },
    )


async def _accept_turn(ws) -> dict:
    return await _send_recv(
        ws,
        {
            "type": "hitl.respond.accept",
            "run_id": _RUN_ID,
            "node_run_id": _NODE_RUN_ID,
            "turn_index": 0,
        },
    )


def _treat_as_remote(api: WebSocketAPI) -> None:
    """Make every connection look non-localhost so owner is decided by subject."""
    treat_as_remote_accounts(api, _PARTICIPANT_EMAIL)


async def _enable_toggle(api: WebSocketAPI) -> None:
    api._store.set_multi_user_write(True)


async def _allowlist_participant(api: WebSocketAPI, access: AccessLevel) -> None:
    api._store.add_allowlist_entry(api._project_id, _PARTICIPANT_EMAIL)
    api._store.set_allowlist_access(api._project_id, _PARTICIPANT_EMAIL, access)


# ----------------------------------------------------------------------
# AC-005 — the four mode/toggle matrix cells
# ----------------------------------------------------------------------


class TestAC005Matrix:
    async def test_oauth_owner_write_allowed(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        try:
            async with await _connect(api, "owner") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "hitl.respond.message_ok"

    async def test_oauth_non_owner_write_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert "oauth-personal" in response["message"]

    async def test_api_key_opt_off_non_owner_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        # toggle left disabled
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert "multi-user write is disabled" in response["message"]

    async def test_api_key_opt_on_read_write_allowed(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        await _enable_toggle(api)
        await _allowlist_participant(api, AccessLevel.READ_WRITE)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "hitl.respond.message_ok"


# ----------------------------------------------------------------------
# AC-010 — access-level matrix layered on AC-005 + the mode gate
# ----------------------------------------------------------------------


class TestAC010AccessMatrix:
    async def test_api_key_on_allowlisted_read_write_allowed(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        await _enable_toggle(api)
        await _allowlist_participant(api, AccessLevel.READ_WRITE)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "hitl.respond.message_ok"

    async def test_api_key_on_allowlisted_read_only_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        await _enable_toggle(api)
        await _allowlist_participant(api, AccessLevel.READ_ONLY)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"

    async def test_api_key_on_not_allowlisted_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        await _enable_toggle(api)
        # participant not added to the allowlist
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"

    async def test_api_key_off_allowlisted_read_write_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        # toggle disabled even though the participant is read-write allowlisted
        await _allowlist_participant(api, AccessLevel.READ_WRITE)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"

    async def test_oauth_toggle_enabled_still_rejects_non_owner(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        # Toggle enabled in config AND participant read-write allowlisted: the
        # oauth-personal mode gate must still reject regardless of allowlist.
        await _enable_toggle(api)
        await _allowlist_participant(api, AccessLevel.READ_WRITE)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert "oauth-personal" in response["message"]


# ----------------------------------------------------------------------
# AC-004 — server-side enforcement: owner via localhost trust
# ----------------------------------------------------------------------


class TestLocalhostTrust:
    async def test_localhost_caller_is_owner_and_may_write(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        # Do NOT flip the seam: the loopback test connection is localhost, so
        # the caller is the owner by localhost-trust even as "participant".
        try:
            async with await _connect(api, "participant") as ws:
                response = await _author_prompt(ws)
        finally:
            await api.stop()
        assert response["type"] == "hitl.respond.message_ok"


# ----------------------------------------------------------------------
# REQ-SERVER-013 AC-001/AC-004 — the accept path (resolving + resuming a turn)
# is an agent-thread write and is gated by the SAME enforcement uniformly.
# ----------------------------------------------------------------------


class TestAcceptPathEnforcement:
    async def test_oauth_owner_accept_allowed(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        try:
            async with await _connect(api, "owner") as ws:
                response = await _accept_turn(ws)
        finally:
            await api.stop()
        assert response["type"] == "hitl.respond.accept_ok"

    async def test_oauth_non_owner_accept_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _accept_turn(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert "oauth-personal" in response["message"]

    async def test_api_key_opt_off_non_owner_accept_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        # toggle left disabled
        try:
            async with await _connect(api, "participant") as ws:
                response = await _accept_turn(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert "multi-user write is disabled" in response["message"]

    async def test_api_key_opt_on_read_write_accept_allowed(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        await _enable_toggle(api)
        await _allowlist_participant(api, AccessLevel.READ_WRITE)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _accept_turn(ws)
        finally:
            await api.stop()
        assert response["type"] == "hitl.respond.accept_ok"

    async def test_api_key_on_read_only_accept_rejected(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        await _enable_toggle(api)
        await _allowlist_participant(api, AccessLevel.READ_ONLY)
        try:
            async with await _connect(api, "participant") as ws:
                response = await _accept_turn(ws)
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"

    async def test_localhost_caller_may_accept(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        # Loopback connection is localhost, so the caller is the owner by
        # localhost-trust even when authenticated as "participant".
        try:
            async with await _connect(api, "participant") as ws:
                response = await _accept_turn(ws)
        finally:
            await api.stop()
        assert response["type"] == "hitl.respond.accept_ok"


class TestWhatAParticipantIsTold:
    """A client learns in advance who may answer, and afterwards who did."""

    @staticmethod
    async def _may_answer(api: WebSocketAPI, id_token: str) -> bool:
        async with await _connect(api, id_token) as ws:
            reply = await _send_recv(
                ws, {"type": "runs.subscribe", "scope": "run", "scope_id": _RUN_ID}
            )
        assert reply["type"] == "runs_subscribed"
        return reply["can_answer"]

    @staticmethod
    async def _answered_by(api: WebSocketAPI, id_token: str) -> dict | None:
        async with await _connect(api, id_token) as ws:
            history = await _send_recv(
                ws, {"type": "hitl.history", "run_id": _RUN_ID, "node_id": "ask"}
            )
        return history["turns"][0].get("answered_by")

    async def test_only_the_owner_may_answer_by_default(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        try:
            assert await self._may_answer(api, "owner") is True
            assert await self._may_answer(api, "participant") is False
        finally:
            await api.stop()

    async def test_a_read_write_participant_may_answer_in_api_key_mode(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _treat_as_remote(api)
        await _enable_toggle(api)
        await _allowlist_participant(api, AccessLevel.READ_WRITE)
        try:
            assert await self._may_answer(api, "participant") is True
        finally:
            await api.stop()

    async def test_history_names_who_answered(self, tmp_path) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        try:
            assert await self._answered_by(api, "participant") is None
            async with await _connect(api, "owner") as ws:
                await _author_prompt(ws)
                await _accept_turn(ws)
            owner = {"display_name": _OWNER_EMAIL, "is_owner": True}
            assert await self._answered_by(api, "owner") == owner | {"is_you": True}
            assert await self._answered_by(api, "participant") == owner | {"is_you": False}
        finally:
            await api.stop()

    async def test_the_owner_recognizes_an_answer_given_on_the_servers_computer(
        self, tmp_path
    ) -> None:
        api = await _build_api(tmp_path, auth_mode=AuthMode.OAUTH_PERSONAL)
        _treat_as_remote(api)
        item = api._store.get_hitl_item_by_node_run(_RUN_ID, _NODE_RUN_ID)
        item.status, item.response, item.answered_by = HitLStatus.RESOLVED, "Alice", "local-owner"
        api._store.save_hitl_item(item)
        try:
            local = {"display_name": None, "is_owner": True}
            assert await self._answered_by(api, "owner") == local | {"is_you": True}
            assert await self._answered_by(api, "participant") == local | {"is_you": False}
        finally:
            await api.stop()
