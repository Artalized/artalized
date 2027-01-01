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

"""The owner sees who may sign in, admits and removes accounts, and ends their sign-ins."""

import asyncio
import json
import stat
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest
import websockets

from artalized_server.accounts import (
    CLOSE_ACCOUNT_REMOVED,
    CLOSE_ACCOUNT_SIGNED_OUT,
    MAX_WAITING_REQUESTS,
    REQUEST_LIFETIME,
    AccountAccess,
)
from artalized_server.auth import VerifiedIdentity
from artalized_server.local_credential import remove_local_credential, write_local_credential
from artalized_server.run_monitor import canonicalize_timestamp
from artalized_server.store import SQLiteStateStore
from tests.test_account_confinement import _address, _ask, start_api  # noqa: F401

_FRIEND = "friend@example.com"
_VISITOR = {"X-Forwarded-For": "203.0.113.9"}


@pytest.fixture
async def api(start_api):  # noqa: F811
    return await start_api(trust_loopback=False, allowed_accounts=frozenset())


async def _sign_in(api, person: str):
    ws = await websockets.connect(_address(api), additional_headers=_VISITOR)
    return ws, await _ask(ws, {"type": "auth", "id_token": person})


async def _owner(api):
    ws, reply = await _sign_in(api, "owner")
    assert reply["type"] == "auth_ok"
    return ws


async def test_an_added_account_signs_in_without_a_restart(api):
    owner = await _owner(api)
    assert (await _sign_in(api, "friend"))[1]["type"] == "auth_error"
    added = await _ask(owner, {"type": "account_add", "email": " Friend@Example.com "})
    assert added == {"type": "account_added", "email": _FRIEND}
    assert (await _sign_in(api, "friend"))[1]["type"] == "auth_ok"
    assert (await _sign_in(api, "stranger"))[1]["type"] == "auth_error"


async def test_a_removed_account_is_disconnected_and_stays_out(start_api):  # noqa: F811
    api = await start_api(trust_loopback=False, allowed_accounts=frozenset({_FRIEND}))
    owner = await _owner(api)
    friend, signed_in = await _sign_in(api, "friend")
    removed = await _ask(owner, {"type": "account_remove", "email": "FRIEND@example.com"})
    assert removed == {
        "type": "account_removed",
        "email": _FRIEND,
        "ended_sign_ins": 1,
        "closed_connections": 1,
    }
    with pytest.raises(websockets.ConnectionClosed) as closed:
        await friend.recv()
    assert closed.value.rcvd.code == CLOSE_ACCOUNT_REMOVED
    # Also with the saved sign-in, and although server.json still lists the account.
    async with websockets.connect(_address(api), additional_headers=_VISITOR) as ws:
        resumed = await _ask(ws, {"type": "resume", "session_token": signed_in["session_token"]})
        assert resumed["type"] == "auth_error"
    assert (await _sign_in(api, "friend"))[1]["type"] == "auth_error"
    accounts = (await _ask(owner, {"type": "accounts_list"}))["accounts"]
    assert [(row["email"], row["access"], row["in_server_config"]) for row in accounts] == [
        ("owner@example.com", "owner", False),
        (_FRIEND, "removed", True),
    ]


async def test_a_sign_in_under_way_during_a_removal_is_refused(api):
    owner = await _owner(api)
    await _ask(owner, {"type": "account_add", "email": _FRIEND})
    create_session = api._create_session

    async def remove_first(identity):
        api._create_session = create_session
        api._store.set_account_access(_FRIEND, AccountAccess.REMOVED)
        return await create_session(identity)

    api._create_session = remove_first
    assert (await _sign_in(api, "friend"))[1]["type"] == "auth_error"


async def test_signing_out_ends_every_sign_in_but_admits_the_account_again(api):
    owner = await _owner(api)
    await _ask(owner, {"type": "account_add", "email": _FRIEND})
    friend, _ = await _sign_in(api, "friend")
    await _sign_in(api, "friend")
    reply = await _ask(owner, {"type": "account_sign_out", "email": _FRIEND})
    assert (reply["ended_sign_ins"], reply["closed_connections"]) == (2, 2)
    with pytest.raises(websockets.ConnectionClosed) as closed:
        await friend.recv()
    assert closed.value.rcvd.code == CLOSE_ACCOUNT_SIGNED_OUT
    assert (await _sign_in(api, "friend"))[1]["type"] == "auth_ok"


async def test_the_owner_can_end_their_own_sign_ins_and_still_gets_the_reply(api):
    owner = await _owner(api)
    reply = await _ask(owner, {"type": "account_sign_out", "email": "owner@example.com"})
    assert reply["type"] == "account_signed_out"
    with pytest.raises(websockets.ConnectionClosed):
        await owner.recv()


async def test_the_list_names_who_is_connected_from_where(api):
    owner = await _owner(api)
    await _ask(owner, {"type": "account_add", "email": _FRIEND})
    await _sign_in(api, "friend")
    async with websockets.connect(_address(api)) as local:
        await _ask(local, {"type": "auth", "id_token": "friend"})
        reply = await _ask(owner, {"type": "accounts_list"})
    assert reply["remote_access"] is True
    owner_row, friend_row = reply["accounts"]
    # The connection that asks is left out.
    assert (owner_row["subject"], owner_row["connections"]) == ("owner-sub", 0)
    assert (friend_row["connections"], friend_row["remote_connections"]) == (2, 1)
    assert friend_row["sign_ins"] == 2
    assert friend_row["connected_since"] and friend_row["last_signed_in_at"]


async def test_programs_of_the_owner_are_not_counted_as_the_owner_s_devices(api):
    api.local_credential = "the-credential"
    owner = await _owner(api)
    async with websockets.connect(_address(api)) as program:
        await _ask(program, {"type": "auth", "local_credential": "the-credential"})
        owner_row, programs_row = (await _ask(owner, {"type": "accounts_list"}))["accounts"]
    assert (owner_row["access"], owner_row["sign_ins"]) == ("owner", 1)
    assert (programs_row["email"], programs_row["subject"]) == (None, None)
    assert (programs_row["access"], programs_row["connections"]) == ("this computer", 1)
    assert programs_row["remote_connections"] == 0


async def test_only_the_owner_may_see_or_change_accounts(api):
    owner = await _owner(api)
    await _ask(owner, {"type": "account_add", "email": _FRIEND})
    friend, _ = await _sign_in(api, "friend")
    for verb in (
        "accounts_list",
        "account_add",
        "account_remove",
        "account_sign_out",
        "account_request_ignore",
        "accounts.subscribe",
    ):
        reply = await _ask(friend, {"type": verb, "email": "stranger@example.com"})
        assert reply["code"] == "not_authorized"
    assert (await _sign_in(api, "stranger"))[1]["type"] == "auth_error"


@pytest.mark.parametrize(
    ("verb", "email", "code"),
    [
        ("account_add", None, "missing_field"),
        ("account_add", "friend", "invalid_email"),
        ("account_remove", "Owner@example.com", "account_is_owner"),
        ("account_remove", "addon@example.com", "account_is_addon"),
    ],
)
async def test_an_unusable_address_is_refused(api, verb, email, code):
    api._store.register_addon_identity("addon@example.com", "Add-on")
    owner = await _owner(api)
    assert (await _ask(owner, {"type": verb, "email": email}))["code"] == code


async def test_sign_ins_and_decisions_are_in_the_audit_trail(api):
    owner = await _owner(api)
    await _ask(owner, {"type": "account_add", "email": _FRIEND})
    await _sign_in(api, "friend")
    await _ask(owner, {"type": "account_remove", "email": _FRIEND})
    events = (await _ask(owner, {"type": "audit_list"}))["entries"]
    recorded = {(event["event_type"], event["caller_identity"]) for event in events}
    assert {
        ("account.signed_in", _FRIEND),
        ("account.allowed", "owner@example.com"),
        ("account.removed", "owner@example.com"),
    } <= recorded


async def test_the_spelling_of_an_address_does_not_matter_for_a_project(api):
    api._store.add_allowlist_entry("p1", "Friend@Example.com")
    api._store.add_allowlist_entry("p1", _FRIEND)
    assert len(api._store.list_allowlist_entries("p1")) == 1
    assert api._store.get_allowlist_entry("p1", _FRIEND) is not None
    owner = await _owner(api)
    removed = await _ask(owner, {"type": "allowlist_remove", "project_id": "p1", "email": _FRIEND})
    assert removed["opened_to_all"] is True


async def _requests(owner) -> list[dict]:
    return (await _ask(owner, {"type": "accounts_list"}))["requests"]


async def _next(ws) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=5))


class TestRequests:
    async def test_a_refused_sign_in_waits_for_the_owner_once(self, api):
        owner = await _owner(api)
        assert await _requests(owner) == []
        for _ in range(3):
            ws, refusal = await _sign_in(api, "friend")
            assert (refusal["email"], refusal["is_requested"]) == (_FRIEND, True)
            # It gives no access.
            assert (await _ask(ws, {"type": "list_projects"}))["type"] != "projects_list"
        [request] = await _requests(owner)
        assert (request["email"], request["attempts"]) == (_FRIEND, 3)
        assert request["first_requested_at"] < request["last_requested_at"]

    async def test_a_subscribed_owner_hears_of_every_change(self, api):
        owner = await _owner(api)
        assert await _ask(owner, {"type": "accounts.subscribe"}) == {
            "type": "accounts.subscribed",
            "requests": [],
        }
        await _sign_in(api, "friend")
        event = await _next(owner)
        assert event["type"] == "account_requests_changed"
        assert [row["email"] for row in event["requests"]] == [_FRIEND]
        # The event to the requester comes after the reply.
        assert (await _ask(owner, {"type": "account_add", "email": _FRIEND}))[
            "type"
        ] == "account_added"
        assert (await _next(owner))["requests"] == []
        assert (await _sign_in(api, "friend"))[1]["type"] == "auth_ok"

    async def test_a_connection_that_did_not_subscribe_gets_no_event(self, api):
        owner = await _owner(api)
        await _sign_in(api, "friend")
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(owner.recv(), timeout=0.3)

    async def test_the_subscription_ends_with_the_sign_in(self, api):
        owner = await _owner(api)
        await _ask(owner, {"type": "accounts.subscribe"})
        assert (await _ask(owner, {"type": "logout"}))["type"] == "logged_out"
        assert not api._account_subs

    async def test_an_ignored_account_does_not_come_back(self, api):
        owner = await _owner(api)
        await _sign_in(api, "friend")
        ignore = {"type": "account_request_ignore", "email": "Friend@example.com"}
        assert await _ask(owner, ignore) == {"type": "account_request_ignored", "email": _FRIEND}
        # The person is not told that they were ignored.
        assert (await _sign_in(api, "friend"))[1]["is_requested"] is True
        assert await _requests(owner) == []
        assert (await _ask(owner, ignore))["code"] == "account_request_not_found"
        await _ask(owner, {"type": "account_add", "email": _FRIEND})
        assert (await _sign_in(api, "friend"))[1]["type"] == "auth_ok"

    async def test_a_removed_account_makes_no_request(self, api):
        owner = await _owner(api)
        await _sign_in(api, "friend")
        await _ask(owner, {"type": "account_remove", "email": _FRIEND})
        assert (await _sign_in(api, "friend"))[1]["is_requested"] is False
        assert await _requests(owner) == []

    async def test_resuming_is_not_a_request(self, api):
        owner = await _owner(api)
        await _ask(owner, {"type": "account_add", "email": _FRIEND})
        signed_in = (await _sign_in(api, "friend"))[1]
        with api._store._writing() as conn:
            conn.execute("DELETE FROM account_access")
        ws = await websockets.connect(_address(api), additional_headers=_VISITOR)
        resumed = await _ask(ws, {"type": "resume", "session_token": signed_in["session_token"]})
        assert (resumed["type"], resumed["is_requested"]) == ("auth_error", False)
        assert await _requests(owner) == []

    async def test_an_address_that_google_did_not_verify_and_an_add_on_make_no_request(self, api):
        owner = await _owner(api)
        ws = await websockets.connect(_address(api), additional_headers=_VISITOR)
        await _ask(ws, {"type": "auth", "id_token": "stranger", "client_kind": "addon"})
        api._verifier.verify = lambda _token: VerifiedIdentity(user_sub="x", email=None)
        refusal = await _ask(ws, {"type": "auth", "id_token": "friend"})
        assert ("email" in refusal, refusal["is_requested"]) == (False, False)
        assert await _requests(owner) == []

    def test_only_so_many_requests_wait(self, tmp_path):
        with _opened_store(tmp_path) as store:
            for number in range(MAX_WAITING_REQUESTS):
                assert store.record_account_request(f"{number}@example.com")
            assert not store.record_account_request("late@example.com")
            assert store.record_account_request("0@example.com")
            assert store.ignore_account_request("1@example.com")
            assert store.record_account_request("late@example.com")
            assert len(store.account_requests()) == MAX_WAITING_REQUESTS

    def test_an_old_request_disappears(self, tmp_path):
        with _opened_store(tmp_path) as store:
            store.record_account_request(_FRIEND)
            store.record_account_request("ignored@example.com")
            store.ignore_account_request("ignored@example.com")
            long_ago = datetime.now(timezone.utc) - REQUEST_LIFETIME - timedelta(minutes=1)
            with store._writing() as conn:
                conn.execute(
                    "UPDATE account_requests SET last_requested_at = ?",
                    (canonicalize_timestamp(long_ago),),
                )
            assert store.account_requests() == []
            store.record_account_request("stranger@example.com")
            # What the owner ignored stays ignored.
            store.record_account_request("ignored@example.com")
            assert [row.email for row in store.account_requests()] == ["stranger@example.com"]


@contextmanager
def _opened_store(folder):
    store = SQLiteStateStore(db_path=folder / "requests.db")
    store.open()
    try:
        yield store
    finally:
        store.close()


class TestLocalCredential:
    async def _present(self, api, credential, **options) -> dict:
        async with websockets.connect(_address(api), **options) as ws:
            return await _ask(ws, {"type": "auth", "local_credential": credential})

    async def test_a_program_of_the_owner_is_the_owner_in_remote_access_mode(self, api):
        api.local_credential = "the-credential"
        async with websockets.connect(_address(api)) as ws:
            assert (await _ask(ws, {"type": "auth"}))["type"] == "auth_error"
            reply = await _ask(ws, {"type": "auth", "local_credential": "the-credential"})
            assert reply["user_id"] == "owner-sub"
            assert (await _ask(ws, {"type": "accounts_list"}))["type"] == "accounts"

    @pytest.mark.parametrize("credential", ["wrong", "", None, "é"])
    async def test_another_value_is_refused(self, api, credential):
        api.local_credential = "the-credential"
        assert (await self._present(api, credential))["type"] == "auth_error"

    async def test_nothing_is_accepted_before_the_server_has_a_credential(self, api):
        assert (await self._present(api, ""))["type"] == "auth_error"

    async def test_a_visitor_through_a_tunnel_is_refused_even_with_it(self, api):
        api.local_credential = "the-credential"
        reply = await self._present(api, "the-credential", additional_headers=_VISITOR)
        assert reply["type"] == "auth_error"

    async def test_a_sandboxed_step_is_refused_even_with_it(self, api, monkeypatch):
        monkeypatch.setattr("artalized_server.api.is_operator_process", lambda *ends: False)
        api.local_credential = "the-credential"
        assert (await self._present(api, "the-credential"))["type"] == "auth_error"

    def test_the_file_is_private_and_changes_at_every_start(self, tmp_path):
        path = tmp_path / "local-access" / "8765"
        first = write_local_credential(path)
        second = write_local_credential(path)
        assert first != second == path.read_text()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
        assert list(path.parent.iterdir()) == [path]
        remove_local_credential(path)
        remove_local_credential(path)
        assert not path.exists()
