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

"""The end of a session: its lifetime, `logout`, and another person on the same connection.

Every test drives real WebSocket connections against a real server. All servers a test starts
share one session database, so a second server sees the sessions of the first, as after a restart.
The tests of a locked database keep the sessions in the state database instead, as in production.
"""

import asyncio
import json
import logging
import sqlite3
import threading
from collections.abc import Awaitable, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import websockets

from artalized_server import api as api_module
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from artalized_server.projects import ProjectRegistry
from artalized_server.public_api import PUBLIC_API_MAJOR
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore
from tests.held_call import HeldCall
from tests.state_poll import stop_state_poll
from tests.test_api import _insert_node_run, _review_item, _seed_node_run, _seed_output_chunks
from tests.update_host import UpdateHost, host_fixture  # noqa: F401

RUN_ID = "run-of-alice"
EVENT = {"type": "run_state_changed", "run_id": RUN_ID, "status": "running"}
UNKNOWN_SESSION = {"type": "auth_error", "error": "Unknown or expired session"}
ADDON = "atlas@addons.example"
# An add-on identity that can sign in with a credential and with an account.
BOB = "bob@example.com"
# A lone surrogate: JSON carries it as an escape, but it cannot be encoded as UTF-8.
UNUSABLE_TOKEN = "\ud800"
# How long a write waits for the lock. Longer than the requests of a passing test take, so
# that a sign-in fails only when the server answered the other requests after it.
LOCK_WAIT_MILLISECONDS = 10_000

StartServer = Callable[..., Awaitable[WebSocketAPI]]


class _Verifier:
    """Accepts the name of a person as that person's token."""

    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token not in ("alice", "bob"):
            raise TokenVerificationError("invalid token")
        return VerifiedIdentity(user_sub=f"{id_token}-sub", email=f"{id_token}@example.com")


@pytest.fixture
async def start_server(tmp_path: Path):
    started = []

    async def start(*, shared_database: bool = False, **options: object) -> WebSocketAPI:
        directory = tmp_path / f"server-{len(started)}"
        directory.mkdir()
        store = SQLiteStateStore(db_path=directory / "state.db")
        store.open()
        sessions = SessionStore(
            (directory / "state.db") if shared_database else (tmp_path / "sessions.db")
        )
        sessions.open()
        registry = PipelineRegistry(store)
        api = WebSocketAPI(
            registry,
            store,
            PipelineRunner(registry, pipeline_fn=lambda *_args: None),
            ProjectRegistry(store),
            None,
            RunMonitorStore(db_path=directory / "state.db"),
            artalized_root=directory,
            verifier=_Verifier(),
            session_store=sessions,
            **options,
        )
        await api.start(host="127.0.0.1", port=0)
        started.append((api, sessions, store))
        return api

    yield start
    for api, sessions, store in started:
        await api.stop()
        sessions.close()
        store.close()


def _connect(api: WebSocketAPI) -> websockets.connect:
    return websockets.connect(f"ws://127.0.0.1:{api._server.sockets[0].getsockname()[1]}")


async def _receive(ws) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=15))


async def _ask(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return await _receive(ws)


async def _sign_in(ws, person: str) -> str:
    reply = await _ask(ws, {"type": "auth", "id_token": person})
    assert reply["type"] == "auth_ok"
    return reply["session_token"]


async def _resume(ws, token: str) -> dict:
    return await _ask(ws, {"type": "resume", "session_token": token})


async def _resume_on_new_connection(api: WebSocketAPI, token: str) -> dict:
    async with _connect(api) as ws:
        return await _resume(ws, token)


async def _subscribe(ws) -> None:
    reply = await _ask(ws, {"type": "runs.subscribe", "scope": "run", "scope_id": RUN_ID})
    assert reply["type"] == "runs_subscribed"


async def _finish_earlier_requests(ws) -> None:
    """Wait until the server is done with the earlier requests of this connection.

    A subscription still replays the state of the run after its reply. A connection handles
    its messages in order, so the reply to one more request comes after that work.
    """
    reply = await _ask(ws, {"type": "no_such_request"})
    assert reply["type"] == "error"


async def _push_event(api: WebSocketAPI) -> None:
    await api._push_to_subscribers(set(api._run_subs.get(RUN_ID, ())), EVENT)


async def _drain(ws) -> list[dict]:
    received = []
    try:
        while True:
            received.append(json.loads(await asyncio.wait_for(ws.recv(), timeout=0.3)))
    except asyncio.TimeoutError:
        return received


def _expire(api: WebSocketAPI, token: str) -> None:
    signed_in = datetime.now(timezone.utc) - timedelta(days=31)
    with sqlite3.connect(api._session_store._db_path) as conn:
        conn.execute(
            "UPDATE sessions SET created_at = ? WHERE token = ?", (signed_in.isoformat(), token)
        )
    conn.close()


def _hold_next_call(
    owner: object, name: str, monkeypatch: pytest.MonkeyPatch, *, after: bool = False
) -> HeldCall:
    """Hold only the next call of a method, before its work or *after* it."""
    held = HeldCall()
    call = getattr(owner, name)

    def held_call(*arguments, **options):
        first = not held.entered.is_set()
        if first and not after:
            held.hold()
        result = call(*arguments, **options)
        if first and after:
            held.hold()
        return result

    monkeypatch.setattr(owner, name, held_call)
    return held


def _hold_next_addon_lookup(api: WebSocketAPI, monkeypatch: pytest.MonkeyPatch) -> HeldCall:
    """Hold only the next lookup, so another connection's `logout` can pass it."""
    return _hold_next_call(api._store, "get_addon_identity", monkeypatch)


@contextmanager
def _locked_database(api: WebSocketAPI) -> Iterator[None]:
    """Hold the write lock of the session database, as another process would."""
    other = sqlite3.connect(api._session_store._db_path, check_same_thread=False)
    try:
        other.execute("BEGIN IMMEDIATE")
        yield
    finally:
        other.close()


def _watch_sign_ins(api: WebSocketAPI, monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """Return an event that is set as soon as the server starts to store a session."""
    started = threading.Event()
    create = api._session_store.create

    def watched_create(identity: VerifiedIdentity):
        started.set()
        return create(identity)

    monkeypatch.setattr(api._session_store, "create", watched_create)
    api._session_store._conn.execute(f"PRAGMA busy_timeout = {LOCK_WAIT_MILLISECONDS}")
    return started


async def _wait_until_set(event: threading.Event) -> None:
    async with asyncio.timeout(15):
        while not event.is_set():
            await asyncio.sleep(0.01)


# --- the lifetime -------------------------------------------------------------------------------


async def test_resume_with_an_expired_session_is_refused(start_server):
    api = await start_server()
    async with _connect(api) as ws:
        token = await _sign_in(ws, "alice")
        _expire(api, token)
        expired = await _resume_on_new_connection(api, token)
        unknown = await _resume_on_new_connection(api, "no-such-token")
        # An open connection is not cut off; the lifetime is checked at `resume`.
        still_open = await _ask(ws, {"type": "list_pipelines"})
    assert expired == unknown == UNKNOWN_SESSION
    assert len(api._session_store) == 0
    assert still_open["type"] == "pipelines_list"


# --- an unusable token and a locked database ----------------------------------------------------


async def test_an_unusable_token_is_treated_as_an_unknown_one(start_server):
    api = await start_server()
    async with _connect(api) as signed_in, _connect(api) as other:
        own = await _sign_in(signed_in, "alice")
        logout = {"type": "logout", "session_token": UNUSABLE_TOKEN}
        try:
            replies = [await _resume(other, UNUSABLE_TOKEN)]
            replies += [await _ask(ws, logout) for ws in (other, other, signed_in)]
            after = await _ask(signed_in, {"type": "list_pipelines"})
        except websockets.ConnectionClosed:
            pytest.fail("an unusable token made the server drop the connection")
    assert replies == [UNKNOWN_SESSION] + [{"type": "logged_out"}] * 3
    assert after["type"] == "auth_error"
    assert await _resume_on_new_connection(api, own) == UNKNOWN_SESSION


async def test_an_expired_token_is_refused_while_its_row_cannot_be_deleted(start_server):
    api = await start_server(shared_database=True)
    async with _connect(api) as ws:
        token = await _sign_in(ws, "alice")
        _expire(api, token)
        with _locked_database(api):
            try:
                expired = await _resume(ws, token)
                unknown = await _resume(ws, "no-such-token")
            except websockets.ConnectionClosed:
                pytest.fail("the server dropped the connection of an expired token")
            assert len(api._session_store) == 1
        assert await _resume(ws, token) == UNKNOWN_SESSION
    assert expired == unknown == UNKNOWN_SESSION
    assert len(api._session_store) == 0


async def test_an_expired_resume_during_a_locked_database_delays_nobody(start_server):
    api = await start_server(shared_database=True)
    async with _connect(api) as first, _connect(api) as second, _connect(api) as third:
        valid = await _sign_in(first, "alice")
        expired = await _sign_in(second, "bob")
        _expire(api, expired)
        with _locked_database(api):
            await second.send(json.dumps({"type": "resume", "session_token": expired}))
            try:
                listed = await _ask(first, {"type": "list_pipelines"})
                resumed = await _resume(third, valid)
                refused = await _receive(second)
            except websockets.ConnectionClosed:
                pytest.fail("the server waited for the lock and dropped a connection")
    assert (listed["type"], resumed["type"]) == ("pipelines_list", "auth_ok")
    assert refused == UNKNOWN_SESSION


@pytest.mark.parametrize("way", ["id_token", "offline_owner", "addon_token", "anonymous"])
async def test_a_sign_in_during_a_locked_database_delays_nobody(start_server, monkeypatch, way):
    api = await start_server(shared_database=True, no_auth=way == "anonymous")
    api._store.register_addon_identity(ADDON, "Branch Atlas")
    sign_in = {
        "id_token": {"type": "auth", "id_token": "bob"},
        "offline_owner": {"type": "auth"},
        "addon_token": {"type": "auth", "addon_token": api._store.issue_addon_credential(ADDON)},
        "anonymous": {"type": "resume"},
    }[way]
    async with _connect(api) as first, _connect(api) as second, _connect(api) as third:
        valid = await _sign_in(first, "alice")
        started = _watch_sign_ins(api, monkeypatch)
        with _locked_database(api):
            await second.send(json.dumps(sign_in))
            await _wait_until_set(started)
            listed = await _ask(first, {"type": "list_pipelines"})
            resumed = await _resume(third, valid)
        # The sign-in still waited for the lock when the others had their answers.
        try:
            signed_in = await _receive(second)
        except websockets.ConnectionClosed:
            pytest.fail("the other requests were answered only after the sign-in had failed")
    assert (listed["type"], resumed["type"]) == ("pipelines_list", "auth_ok")
    assert signed_in["type"] == "auth_ok"


async def test_many_sign_ins_during_a_locked_database_leave_threads_for_others(
    start_server, monkeypatch
):
    api = await start_server(shared_database=True)
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(2))
    async with _connect(api) as first, _connect(api) as other:
        valid = await _sign_in(first, "alice")
        started = _watch_sign_ins(api, monkeypatch)
        async with _connect(api) as one, _connect(api) as two, _connect(api) as three:
            waiting = (one, two, three)
            with _locked_database(api):
                for ws in waiting:
                    await ws.send(json.dumps({"type": "auth", "id_token": "bob"}))
                await _wait_until_set(started)
                resumed = await _resume(other, valid)
            try:
                signed_in = [await _receive(ws) for ws in waiting]
            except websockets.ConnectionClosed:
                pytest.fail("the resume was answered only after a sign-in had failed")
    assert resumed["type"] == "auth_ok"
    assert [reply["type"] for reply in signed_in] == ["auth_ok"] * 3


async def test_first_anonymous_clients_during_a_locked_database_share_one_session(
    start_server, monkeypatch
):
    api = await start_server(shared_database=True, no_auth=True)
    async with _connect(api) as first, _connect(api) as second, _connect(api) as third:
        await _sign_in(first, "alice")
        started = _watch_sign_ins(api, monkeypatch)
        with _locked_database(api):
            for ws in (second, third):
                await ws.send(json.dumps({"type": "resume"}))
            await _wait_until_set(started)
            await _ask(first, {"type": "list_pipelines"})
        try:
            tokens = {(await _receive(ws))["session_token"] for ws in (second, third)}
        except websockets.ConnectionClosed:
            pytest.fail("the other request was answered only after the sign-in had failed")
    assert len(tokens) == 1
    # The session of alice and the shared one.
    assert len(api._session_store) == 2


async def test_an_addon_withdrawal_during_a_lock_still_answers_the_owner(
    start_server, monkeypatch, caplog
):
    api = await start_server(shared_database=True)
    api._store.register_addon_identity(ADDON, "Branch Atlas")
    credential = api._store.issue_addon_credential(ADDON)
    withdraw = api._store.unregister_addon_identity
    async with _connect(api) as owner, _connect(api) as addon:
        await _sign_in(owner, "alice")
        token = (await _ask(addon, {"type": "auth", "addon_token": credential}))["session_token"]
        api._session_store._conn.execute("PRAGMA busy_timeout = 50")
        with ExitStack() as locks:

            def withdraw_then_lock(identity: str) -> bool:
                withdrawn = withdraw(identity)
                locks.enter_context(_locked_database(api))
                return withdrawn

            monkeypatch.setattr(api._store, "unregister_addon_identity", withdraw_then_lock)
            try:
                reply = await _ask(owner, {"type": "addon_unregister", "identity": ADDON})
                after = await _ask(owner, {"type": "list_pipelines"})
            except websockets.ConnectionClosed:
                pytest.fail("the withdrawal dropped the connection of the owner")
            with pytest.raises(websockets.ConnectionClosed):
                await _receive(addon)
    assert reply == {"type": "addon_unregistered", "identity": ADDON}
    assert after["type"] == "pipelines_list"
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert [ADDON in message for message in warnings if "session" in message] == [True]
    assert token not in "".join(warnings)
    assert (await _resume_on_new_connection(api, token))["code"] == "addon_withdrawn"


# --- the withdrawal of an add-on ----------------------------------------------------------------


def _register_bob(api: WebSocketAPI) -> dict:
    """Register bob's identity as an add-on and return its sign-in with the credential."""
    api._store.register_addon_identity(BOB, "Branch Atlas")
    return {"type": "auth", "addon_token": api._store.issue_addon_credential(BOB)}


async def _token_of_a_closed_connection(api: WebSocketAPI, sign_in: dict) -> str:
    async with _connect(api) as ws:
        reply = await _ask(ws, sign_in)
    assert reply["type"] == "auth_ok"
    async with asyncio.timeout(15):
        while any(session.email == BOB for session in api._authenticated.values()):
            await asyncio.sleep(0.01)
    return reply["session_token"]


async def _change_addon(owner, verb: str, expected: str) -> dict:
    reply = await _ask(owner, {"type": verb, "identity": BOB})
    assert reply["type"] == expected
    return reply


async def _withdraw_and(owner, next_step: str) -> dict:
    await _change_addon(owner, "addon_unregister", "addon_unregistered")
    expected = {"addon_release": "addon_released", "addon_register": "addon_registered"}
    return await _change_addon(owner, next_step, expected[next_step])


def _rows_of_bob(path: Path, table: str, column: str) -> list[tuple]:
    conn = sqlite3.connect(path)
    try:
        return conn.execute(f"SELECT * FROM {table} WHERE {column} = ?", (BOB,)).fetchall()
    finally:
        conn.close()


@pytest.mark.parametrize("next_step", ["addon_release", "addon_register"])
@pytest.mark.parametrize("connected", [True, False])
@pytest.mark.parametrize("way", ["addon_token", "id_token"])
async def test_a_session_from_before_a_withdrawal_never_works_again(
    start_server, way, connected, next_step
):
    api = await start_server()
    account = {"type": "auth", "id_token": "bob"}
    sign_in = {"addon_token": _register_bob(api), "id_token": account}[way]
    api._store.register_addon_identity(ADDON, "Other")
    sign_in_other = {"type": "auth", "addon_token": api._store.issue_addon_credential(ADDON)}
    async with _connect(api) as owner, _connect(api) as addon, _connect(api) as other:
        kept = [await _sign_in(owner, "alice"), (await _ask(other, sign_in_other))["session_token"]]
        if connected:
            token = (await _ask(addon, sign_in))["session_token"]
        else:
            token = await _token_of_a_closed_connection(api, sign_in)
        changed = await _withdraw_and(owner, next_step)
        assert await _resume_on_new_connection(api, token) == UNKNOWN_SESSION
        assert [(await _resume_on_new_connection(api, t))["type"] for t in kept] == ["auth_ok"] * 2
    if next_step == "addon_register":
        sign_in_again = {"type": "auth", "addon_token": changed["credential"]}
    else:
        sign_in_again = account
    async with _connect(api) as ws:
        signed_in = await _ask(ws, sign_in_again)
    expected = {"addon_release": "user", "addon_register": "addon"}[next_step]
    assert (signed_in["type"], signed_in["principal"]) == ("auth_ok", expected)


@pytest.mark.parametrize("verb", ["addon_release", "addon_register"])
async def test_a_release_or_registration_needs_the_old_sessions_gone(start_server, caplog, verb):
    api = await start_server(shared_database=True)
    _register_bob(api)
    api._store.unregister_addon_identity(BOB)
    # As left behind by a withdrawal that could not remove it.
    identity = VerifiedIdentity(user_sub="bob-sub", email=BOB)
    token = api._session_store.create(identity).token
    for store in (api._session_store, api._store):
        store._conn.execute("PRAGMA busy_timeout = 50")
    request = {"type": verb, "identity": BOB}
    if verb == "addon_register":
        request |= {
            "label": "New name",
            "manifest": {
                "manifest_version": 1,
                "addon": BOB,
                "name": "New name",
                "version": "1.0.0",
                "api_major": PUBLIC_API_MAJOR,
                "capabilities": [],
            },
        }
    tables = ("addon_identities", "addon_credentials")

    def registry() -> list[list[tuple]]:
        return [_rows_of_bob(api._store._db_path, table, "identity") for table in tables]

    async with _connect(api) as owner:
        await _sign_in(owner, "alice")
        before = registry()
        with _locked_database(api):
            try:
                refused = await _ask(owner, request)
                after = await _ask(owner, {"type": "list_pipelines"})
            except websockets.ConnectionClosed:
                pytest.fail("the refusal dropped the connection of the owner")
        unchanged = registry()
        accepted = await _ask(owner, request)
    message = refused.pop("message")
    assert refused == {
        "type": "error",
        "code": "addon_sessions_not_removed",
        "field": "identity",
        "identity": BOB,
    }
    assert "try again" in message
    assert after["type"] == "pipelines_list"
    assert unchanged == before
    assert accepted["type"] in ("addon_released", "addon_registered")
    assert await _resume_on_new_connection(api, token) == UNKNOWN_SESSION
    assert token not in message + "".join(record.getMessage() for record in caplog.records)


async def test_a_withdrawal_waits_for_a_registration_in_progress(start_server, monkeypatch):
    api = await start_server()
    token = await _token_of_a_closed_connection(api, _register_bob(api))
    api._session_store._conn.execute("PRAGMA busy_timeout = 50")
    async with _connect(api) as first, _connect(api) as second:
        await _sign_in(first, "alice")
        await _sign_in(second, "alice")
        held = _hold_next_call(api._store, "register_addon_identity", monkeypatch)
        with _locked_database(api):
            await first.send(json.dumps({"type": "addon_register", "identity": BOB}))
            assert await asyncio.to_thread(held.entered.wait, 10)
            await second.send(json.dumps({"type": "addon_unregister", "identity": BOB}))
            early = await _drain(second)
            held.release()
            registered = await _receive(first)
            withdrawn = early[0] if early else await _receive(second)
    assert not held.gave_up
    assert (registered["type"], withdrawn["type"]) == ("addon_registered", "addon_unregistered")
    # The session could not be removed, so only the withdrawn identity keeps it out.
    assert (await _resume_on_new_connection(api, token)).get("code") == "addon_withdrawn"


async def test_a_withdrawal_closes_a_connection_from_before_the_registration(start_server):
    api = await start_server()
    async with _connect(api) as owner, _connect(api) as early:
        await _sign_in(owner, "alice")
        await _sign_in(early, "bob")
        _register_bob(api)
        await _change_addon(owner, "addon_unregister", "addon_unregistered")
        with pytest.raises(websockets.ConnectionClosed):
            await _ask(early, {"type": "list_pipelines"})


async def test_a_withdrawal_of_the_requesters_own_identity_is_answered(start_server):
    api = await start_server(no_auth=True)
    async with _connect(api) as requester, _connect(api) as other:
        await _sign_in(requester, "bob")
        await _sign_in(other, "bob")
        _register_bob(api)
        try:
            await _change_addon(requester, "addon_unregister", "addon_unregistered")
        except websockets.ConnectionClosed:
            pytest.fail("the withdrawal closed the connection before the reply")
        for connection in (requester, other):
            with pytest.raises(websockets.ConnectionClosed):
                await _receive(connection)


@pytest.mark.parametrize("next_step", ["addon_release", "addon_register"])
async def test_a_resume_in_progress_during_a_withdrawal_is_refused(
    start_server, monkeypatch, next_step
):
    api = await start_server()
    token = await _token_of_a_closed_connection(api, _register_bob(api))
    async with _connect(api) as owner, _connect(api) as addon:
        await _sign_in(owner, "alice")
        held = _hold_next_addon_lookup(api, monkeypatch)
        await addon.send(json.dumps({"type": "resume", "session_token": token}))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _withdraw_and(owner, next_step)
        held.release()
        resumed = await _receive(addon)
    assert not held.gave_up
    assert resumed == UNKNOWN_SESSION
    assert await _resume_on_new_connection(api, token) == UNKNOWN_SESSION


@pytest.mark.parametrize(
    ("next_step", "removable"),
    [("addon_release", True), ("addon_register", True), ("addon_release", False)],
)
async def test_a_credential_sign_in_in_progress_during_a_withdrawal_is_refused(
    start_server, monkeypatch, caplog, next_step, removable
):
    api = await start_server()
    sign_in = _register_bob(api)
    created = []
    create = api._session_store.create

    def recorded_create(identity: VerifiedIdentity):
        created.append(create(identity))
        return created[-1]

    def failing_revoke(_token: str) -> bool:
        raise sqlite3.OperationalError("database is locked")

    async with _connect(api) as owner, _connect(api) as addon:
        await _sign_in(owner, "alice")
        monkeypatch.setattr(api._session_store, "create", recorded_create)
        if not removable:
            monkeypatch.setattr(api._session_store, "revoke", failing_revoke)
        held = _hold_next_call(api._store, "resolve_addon_credential", monkeypatch, after=True)
        await addon.send(json.dumps(sign_in))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _withdraw_and(owner, next_step)
        held.release()
        reply = await _receive(addon)
    assert not held.gave_up
    assert (reply["type"], reply.get("code")) == ("auth_error", "invalid_addon_credential")
    [session] = created
    assert await _resume_on_new_connection(api, session.token) == UNKNOWN_SESSION
    left = _rows_of_bob(api._session_store._db_path, "sessions", "email")
    assert len(left) == (0 if removable else 1)
    written = json.dumps(reply) + "".join(record.getMessage() for record in caplog.records)
    assert session.token not in written


async def test_a_resume_that_read_the_old_registration_is_refused(start_server, monkeypatch):
    api = await start_server()
    token = await _token_of_a_closed_connection(api, _register_bob(api))
    api._session_store._conn.execute("PRAGMA busy_timeout = 50")
    async with _connect(api) as owner, _connect(api) as addon:
        await _sign_in(owner, "alice")
        held = _hold_next_call(api._store, "get_addon_identity", monkeypatch, after=True)
        await addon.send(json.dumps({"type": "resume", "session_token": token}))
        assert await asyncio.to_thread(held.entered.wait, 10)
        # The session stays stored, so only a second look at the registry can refuse it.
        with _locked_database(api):
            await _change_addon(owner, "addon_unregister", "addon_unregistered")
        held.release()
        resumed = await _receive(addon)
    assert not held.gave_up
    assert (resumed["type"], resumed.get("code")) == ("auth_error", "addon_withdrawn")


async def test_an_account_sign_in_during_a_release_waits_for_it(start_server, monkeypatch):
    api = await start_server()
    _register_bob(api)
    api._store.unregister_addon_identity(BOB)
    async with _connect(api) as owner, _connect(api) as ws:
        await _sign_in(owner, "alice")
        held = _hold_next_call(api._store, "release_addon_identity", monkeypatch)
        await owner.send(json.dumps({"type": "addon_release", "identity": BOB}))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await ws.send(json.dumps({"type": "auth", "id_token": "bob"}))
        early = await _drain(ws)
        held.release()
        assert early == []
        signed_in = await _receive(ws)
    assert not held.gave_up
    assert (signed_in["type"], signed_in["principal"]) == ("auth_ok", "user")


async def test_a_credential_session_of_a_released_identity_is_refused(start_server):
    api = await start_server()
    # As left behind by a withdrawal and release of an earlier server version.
    identity = VerifiedIdentity(user_sub=f"addon:{ADDON}", email=ADDON)
    token = api._session_store.create(identity).token
    assert await _resume_on_new_connection(api, token) == UNKNOWN_SESSION


# --- logout -------------------------------------------------------------------------------------


async def test_logout_ends_the_session_on_every_connection(start_server):
    api = await start_server()
    async with _connect(api) as first, _connect(api) as second:
        token = await _sign_in(first, "alice")
        assert (await _resume(second, token))["type"] == "auth_ok"
        await _subscribe(second)

        assert await _ask(first, {"type": "logout"}) == {"type": "logged_out"}

        assert await _resume(first, token) == UNKNOWN_SESSION
        assert await _resume_on_new_connection(api, token) == UNKNOWN_SESSION
        await api.broadcast({"type": "hitl.pending", "run_id": RUN_ID})
        await _push_event(api)
        assert await _drain(second) == []
        assert (await _ask(second, {"type": "list_pipelines"}))["type"] == "auth_error"
        assert api._run_subs == {}


async def test_a_logout_during_a_resume_leaves_nothing_bound(start_server, monkeypatch):
    api = await start_server()
    async with _connect(api) as first, _connect(api) as second:
        token = await _sign_in(first, "alice")
        held = _hold_next_addon_lookup(api, monkeypatch)
        await second.send(json.dumps({"type": "resume", "session_token": token}))
        assert await asyncio.to_thread(held.entered.wait, 10)
        logged_out = await _ask(first, {"type": "logout"})
        held.release()
        resumed = await _receive(second)
        after = await _ask(second, {"type": "list_pipelines"})
    assert not held.gave_up
    assert logged_out == {"type": "logged_out"}
    assert resumed == UNKNOWN_SESSION
    assert after["type"] == "auth_error"


async def test_a_request_in_flight_when_its_session_ends_is_refused(start_server, monkeypatch):
    api = await start_server()
    async with _connect(api) as first, _connect(api) as second:
        token = await _sign_in(first, "alice")
        await _resume(second, token)
        # A change of the add-on registry makes the next request look its identity up again.
        api._store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        held = _hold_next_addon_lookup(api, monkeypatch)
        await second.send(json.dumps({"type": "list_pipelines"}))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _ask(first, {"type": "logout"})
        held.release()
        reply = await _receive(second)
    assert not held.gave_up
    assert reply["type"] == "auth_error"


@pytest.mark.parametrize(
    "decider", [{"kind": "user", "id": "alice-sub"}, {"kind": "addon", "id": "alice@example.com"}]
)
async def test_a_review_decision_in_flight_when_its_session_ends_keeps_its_decider(
    start_server, monkeypatch, decider
):
    api = await start_server()
    record = api._registry.register("/ws", "pipeline.yaml")
    api._store.save_hitl_item(_review_item(record.id, RUN_ID, "review-1"))
    _insert_node_run(api._store, "review-1", RUN_ID)
    if decider["kind"] == "addon":
        api._store.register_addon_identity(decider["id"], "Alice add-on")
        api._store.grant_addon_capability(decider["id"], Capability.WRITE, GLOBAL_SCOPE, "")
    held = HeldCall()
    read_item = api._store.get_hitl_item_by_node_run

    def held_read(run_id: str, node_run_id: str):
        if not held.entered.is_set():
            held.hold()
        return read_item(run_id, node_run_id)

    async with _connect(api) as first, _connect(api) as second:
        await _resume(second, await _sign_in(first, "alice"))
        monkeypatch.setattr(api._store, "get_hitl_item_by_node_run", held_read)
        decide = {
            "type": "hitl.review.decide",
            "run_id": RUN_ID,
            "node_run_id": "review-1",
            "decision": "approved",
            "edited_output": "edit",
        }
        await second.send(json.dumps(decide))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _ask(first, {"type": "logout"})
        held.release()
        reply = await _receive(second)
        after = await _ask(second, {"type": "list_pipelines"})
    assert not held.gave_up
    assert reply["type"] == "hitl.review.decide_ok"
    assert json.loads(read_item(RUN_ID, "review-1").response)["deciding_identity"] == decider
    audited = api._store.list_audit_events("agent_thread.write_allowed")
    assert [event.caller_identity for event in audited] == ["alice-sub"]
    # Only the request that was already accepted keeps its caller.
    assert after["type"] == "auth_error"


async def test_a_push_in_flight_when_a_session_ends_is_not_delivered(start_server, monkeypatch):
    api = await start_server()
    async with _connect(api) as first, _connect(api) as second:
        token = await _sign_in(first, "alice")
        await _resume(second, token)
        await _subscribe(second)
        await _finish_earlier_requests(second)
        api._store.register_addon_identity("atlas@addons.example", "Branch Atlas")
        held = _hold_next_addon_lookup(api, monkeypatch)
        push = asyncio.create_task(_push_event(api))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _ask(first, {"type": "logout"})
        held.release()
        await push
        assert await _drain(second) == []
    assert not held.gave_up


async def test_logout_with_a_token_needs_no_sign_in(start_server):
    api = await start_server()
    async with _connect(api) as ws:
        token = await _sign_in(ws, "alice")
    async with _connect(api) as ws:
        known = await _ask(ws, {"type": "logout", "session_token": token})
        unknown = await _ask(ws, {"type": "logout", "session_token": "no-such-token"})
        without = await _ask(ws, {"type": "logout"})
    assert known == unknown == {"type": "logged_out"}
    assert without["type"] == "auth_error"
    assert await _resume_on_new_connection(api, token) == UNKNOWN_SESSION


async def test_logout_with_a_token_also_ends_the_connections_own_session(start_server):
    api = await start_server()
    async with _connect(api) as first, _connect(api) as second:
        own = await _sign_in(first, "alice")
        named = await _sign_in(second, "bob")
        reply = await _ask(first, {"type": "logout", "session_token": named})
        assert (await _ask(second, {"type": "list_pipelines"}))["type"] == "auth_error"
    assert reply == {"type": "logged_out"}
    assert await _resume_on_new_connection(api, own) == UNKNOWN_SESSION
    assert await _resume_on_new_connection(api, named) == UNKNOWN_SESSION


async def test_logout_with_an_expired_token_ends_the_connections_open_on_it(start_server):
    api = await start_server()
    async with _connect(api) as signed_in, _connect(api) as other:
        token = await _sign_in(signed_in, "alice")
        _expire(api, token)
        reply = await _ask(other, {"type": "logout", "session_token": token})
        assert reply == {"type": "logged_out"}
        assert (await _ask(signed_in, {"type": "list_pipelines"}))["type"] == "auth_error"


async def test_other_sessions_of_the_same_person_survive_a_logout(start_server):
    api = await start_server()
    async with _connect(api) as first, _connect(api) as second:
        await _sign_in(first, "alice")
        other = await _sign_in(second, "alice")
        await _ask(first, {"type": "logout"})
        assert (await _ask(second, {"type": "list_pipelines"}))["type"] == "pipelines_list"
    assert (await _resume_on_new_connection(api, other))["type"] == "auth_ok"


async def test_no_token_in_log_lines_or_error_messages(start_server, caplog):
    caplog.set_level(logging.DEBUG, logger="artalized_server")
    api = await start_server()
    async with _connect(api) as first, _connect(api) as second, _connect(api) as third:
        ended = await _sign_in(first, "alice")
        await _resume(second, ended)
        expired = await _sign_in(third, "bob")
        _expire(api, expired)
        tokens = [ended, expired, "no-such-token"]
        replies = [
            await _resume_on_new_connection(api, "no-such-token"),
            await _resume_on_new_connection(api, expired),
            await _ask(first, {"type": "logout", "session_token": ended}),
            await _ask(second, {"type": "list_pipelines"}),
            await _ask(second, {"type": "logout", "session_token": "no-such-token"}),
            await _resume_on_new_connection(api, ended),
        ]
    assert [reply["type"] for reply in replies].count("auth_error") == 4
    written = json.dumps(replies) + "".join(
        record.getMessage() for record in caplog.records if record.name.startswith("artalized")
    )
    assert [token for token in tokens if token in written] == []


# --- another person on the connection -----------------------------------------------------------


@pytest.mark.parametrize("verb", ["auth", "resume"])
async def test_another_person_on_the_connection_ends_the_earlier_subscriptions(start_server, verb):
    api = await start_server()
    async with _connect(api) as ws, _connect(api) as other:
        token_of_bob = await _sign_in(other, "bob")
        await _sign_in(ws, "alice")
        await _subscribe(ws)
        if verb == "auth":
            await _sign_in(ws, "bob")
        else:
            assert (await _resume(ws, token_of_bob))["type"] == "auth_ok"
        await _push_event(api)
        assert await _drain(ws) == []


async def test_signing_in_again_as_the_same_person_keeps_the_subscriptions(start_server):
    api = await start_server()
    async with _connect(api) as ws:
        await _sign_in(ws, "alice")
        await _subscribe(ws)
        await _sign_in(ws, "alice")
        refused = await _ask(ws, {"type": "auth", "id_token": "nobody"})
        assert refused["type"] == "auth_error"
        await _push_event(api)
        assert await _drain(ws) == [EVENT]


# --- the anonymous session of no-auth mode ------------------------------------------------------


@pytest.mark.parametrize("restarted", [False, True])
async def test_a_stored_anonymous_token_is_not_the_owner(
    host: UpdateHost,  # noqa: F811
    start_server: StartServer,
    restarted: bool,
):
    api = await start_server(no_auth=True, server_updates=host.updates())
    async with _connect(api) as ws:
        token = (await _ask(ws, {"type": "resume"}))["session_token"]
    if restarted:
        api = await start_server(no_auth=True, server_updates=host.updates())
    upgrade = {
        "type": "server.upgrade",
        "client_public_api_major": 2,
        "confirm": True,
    }
    async with _connect(api) as ws:
        resumed = await _resume(ws, token)
        restart = await _ask(ws, {"type": "admin_restart"})
        upgraded = await _ask(ws, upgrade)
    assert (resumed["type"], resumed["session_token"]) == ("auth_ok", token)
    assert restart.get("code") == "not_authorized"
    assert upgraded.get("code") == "not_authorized"
    assert host.launched() == []


@pytest.mark.parametrize("names_the_token", [False, True])
async def test_an_anonymous_logout_leaves_other_anonymous_clients_connected(
    start_server, names_the_token
):
    api = await start_server(no_auth=True)
    async with _connect(api) as first, _connect(api) as second:
        token = (await _ask(first, {"type": "resume"}))["session_token"]
        await _resume(second, token)
        await _subscribe(second)
        logout = {"type": "logout"}
        if names_the_token:
            logout["session_token"] = token
        assert await _ask(first, logout) == {"type": "logged_out"}
        await _push_event(api)
        assert await _drain(second) == [EVENT]
    assert (await _resume_on_new_connection(api, token))["session_token"] == token


# --- events on their way ------------------------------------------------------------------------


@pytest.mark.parametrize("push", ["subscribers", "broadcast"])
@pytest.mark.parametrize(("next_person", "expected"), [("bob", []), ("alice", [EVENT])])
async def test_an_event_in_flight_reaches_only_the_person_it_was_meant_for(
    start_server, monkeypatch, push, next_person, expected
):
    api = await start_server()
    async with _connect(api) as ws:
        await _sign_in(ws, "alice")
        await _subscribe(ws)
        await _finish_earlier_requests(ws)
        # A change of the add-on registry makes the next push look its recipients up again.
        api._store.register_addon_identity(ADDON, "Branch Atlas")
        held = _hold_next_addon_lookup(api, monkeypatch)
        pushing = asyncio.create_task(
            _push_event(api) if push == "subscribers" else api.broadcast(EVENT)
        )
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _sign_in(ws, next_person)
        held.release()
        await pushing
        assert await _drain(ws) == expected
    assert not held.gave_up


@pytest.mark.parametrize("verb", ["read", "write"])
@pytest.mark.parametrize(
    ("next_person", "expected"), [("bob", []), ("alice", ["pipeline.stub_run_warning"])]
)
async def test_a_stub_run_warning_reaches_only_the_person_who_asked(
    start_server, monkeypatch, tmp_path, verb, next_person, expected
):
    api = await start_server()
    (tmp_path / "pipeline.yaml").write_text("nodes: []\n")
    held = HeldCall()
    monkeypatch.setattr(
        api_module, "_stub_run_warning_text", lambda *_: held.hold() or "node 'x' failed"
    )
    monkeypatch.setattr(api_module, "_invoke_stub_coverage_generate_cli", lambda *_: None)
    request = {
        "type": f"pipeline.{verb}",
        "workspace": str(tmp_path),
        "pipeline_config": "pipeline.yaml",
    }
    if verb == "write":
        request["yaml"] = "nodes: []\n"
    async with _connect(api) as ws:
        await _sign_in(ws, "alice")
        assert (await _ask(ws, request))["type"] == f"pipeline.{verb}_ok"
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _sign_in(ws, next_person)
        held.release()
        received = [event["type"] for event in await _drain(ws)]
    assert not held.gave_up
    assert received == expected


async def test_a_late_addon_lookup_leaves_the_next_addon_classified(start_server, monkeypatch):
    api = await start_server()
    for person in ("alice", "bob"):
        api._store.register_addon_identity(f"{person}@example.com", person)
    api._store.grant_addon_capability("alice@example.com", Capability.READ, GLOBAL_SCOPE, "")
    async with _connect(api) as ws:
        await _sign_in(ws, "alice")
        await _subscribe(ws)
        api._store.register_addon_identity(ADDON, "Branch Atlas")
        held = _hold_next_addon_lookup(api, monkeypatch)
        pushing = asyncio.create_task(_push_event(api))
        assert await asyncio.to_thread(held.entered.wait, 10)
        await _sign_in(ws, "bob")
        held.release()
        await pushing
        # Bob holds no grant, so the answer shows whose grants the server used.
        refused = await _ask(ws, {"type": "runs.subscribe", "scope": "run", "scope_id": RUN_ID})
        received = await _drain(ws)
    assert not held.gave_up
    assert refused["type"] == "error"
    assert received == []


async def test_an_addon_that_signs_in_again_in_flight_is_still_checked_for_grants(
    start_server, monkeypatch
):
    api = await start_server()
    api._store.register_addon_identity(ADDON, "Branch Atlas")
    sign_in = {"type": "auth", "addon_token": api._store.issue_addon_credential(ADDON)}
    async with _connect(api) as first, _connect(api) as addon, _connect(api) as last:
        await _sign_in(first, "alice")
        await _ask(addon, sign_in)
        await _sign_in(last, "bob")
        recipients = list(api._authenticated)
        api._store.register_addon_identity("other@addons.example", "Other")
        holds = {"alice@example.com": HeldCall(), "bob@example.com": HeldCall()}
        lookup = api._store.get_addon_identity

        def held_lookup(identity: str):
            if identity in holds:
                holds[identity].hold()
            return lookup(identity)

        monkeypatch.setattr(api._store, "get_addon_identity", held_lookup)
        # In this order the add-on is looked up while it is signed out, between the two holds.
        checking = asyncio.create_task(api._authorized_recipients(recipients, EVENT))
        assert await asyncio.to_thread(holds["alice@example.com"].entered.wait, 10)
        await _ask(addon, {"type": "logout"})
        holds["alice@example.com"].release()
        assert await asyncio.to_thread(holds["bob@example.com"].entered.wait, 10)
        assert (await _ask(addon, sign_in))["type"] == "auth_ok"
        holds["bob@example.com"].release()
        allowed = await checking
    assert set(allowed) == {recipients[0], recipients[2]}


@pytest.mark.parametrize(
    ("held_read", "held_call", "sent_before"),
    [
        ("get_run_state", 1, []),
        ("get_node_name_map_for_run", 1, ["run_state_changed"]),
        (
            "list_output_chunks_for_run",
            1,
            ["run_state_changed", "node_run_state_changed", "node_run_state_changed"],
        ),
        (
            "get_short_id_for_node_run",
            2,
            ["run_state_changed"]
            + ["node_run_state_changed"] * 2
            + ["node.output_chunk"] * 2
            + ["hitl.pending"],
        ),
    ],
)
async def test_a_replay_stops_when_the_session_ends(
    start_server, monkeypatch, held_read, held_call, sent_before
):
    api = await start_server()
    # The poll loop uses the same reads and sends to the same subscriber.
    await stop_state_poll(api)
    record = api._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(api._store, pipeline_id=record.id, run_id=RUN_ID, node_run_id="node-run-1")
    _insert_node_run(api._store, "node-run-2", RUN_ID)
    _seed_output_chunks(api._store._db_path, RUN_ID, "node-run-1", ["alpha", "beta"])
    for node_run_id in ("node-run-1", "node-run-2"):
        api._store.save_hitl_item(_review_item(record.id, RUN_ID, node_run_id))
    held = HeldCall()
    read = getattr(api._run_monitor, held_read)
    calls = []

    def held_reader(*arguments):
        calls.append(arguments)
        if len(calls) == held_call:
            held.hold()
        return read(*arguments)

    async with _connect(api) as first, _connect(api) as second:
        await _resume(second, await _sign_in(first, "alice"))
        monkeypatch.setattr(api._run_monitor, held_read, held_reader)
        await _subscribe(second)
        assert await asyncio.to_thread(held.entered.wait, 10)
        before = [event["type"] for event in await _drain(second)]
        await _ask(first, {"type": "logout"})
        held.release()
        after = await _drain(second)
        refused = await _ask(second, {"type": "list_pipelines"})
    assert not held.gave_up
    assert before == sent_before
    assert after == []
    assert refused["type"] == "auth_error"
