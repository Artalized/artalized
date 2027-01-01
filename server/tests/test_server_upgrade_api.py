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

"""``server.upgrade`` over the WebSocket API (REQ-PLATFORM-081): its gates and the hand-over.

A stand-in for ``artalized server start-upgrade`` takes over the marker as the supervisor does.
"""

import asyncio
import json
import logging
import threading
import time

import pytest

from artalized_pipeline.upgrade_state import (
    create_upgrade_marker,
    read_upgrade_in_progress,
    upgrade_plan_path,
)
from artalized_server.api import WebSocketAPI
from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from tests.test_admin_lifecycle import start_run
from tests.update_host import (  # noqa: F401
    ADDON_EMAIL,
    UpdateHost,
    exchange,
    host_fixture,
    start_api_fixture,
)

#: What the manifest of the loopback site gives for version 0.2.0.
_API_MAJOR = 2
_REQUEST = {"type": "server.upgrade", "target_version": "0.2.0"}
_RESULT = {
    "previous_version": "0.1.0",
    "target_version": "0.2.0",
    "outcome": "rolled_back",
    "error": "the install command ended with exit code 1",
    "rollback_error": None,
    "manual_steps": [],
    "finished_at": "2026-12-24T10:00:00Z",
}


async def _send_as(api: WebSocketAPI, token: str, message: dict) -> dict:
    return await exchange(api, {"type": "auth", "id_token": token}, message)


async def _upgrade_as(api: WebSocketAPI, token: str, api_major: object, **fields: object) -> dict:
    request = {**_REQUEST, "client_public_api_major": api_major, **fields}
    return await _send_as(api, token, request)


def _marker(host: UpdateHost):
    return read_upgrade_in_progress(host.upgrade_directory)


def _assert_refused(host: UpdateHost, reply: dict, code: str) -> None:
    assert (reply["type"], reply.get("code")) == ("error", code)
    assert reply["message"]
    assert host.launched() == []
    assert _marker(host) is None


# --- the hand-over to the supervisor ------------------------------------------------------------


async def test_the_owner_starts_an_upgrade(host, start_api):
    reply = await _upgrade_as(await start_api(host.updates()), "owner", _API_MAJOR)
    assert reply["type"] == "server.upgrade_started"
    marker = _marker(host)
    assert reply == {
        "type": "server.upgrade_started",
        "attempt_id": marker.attempt_id,
        "target_version": "0.2.0",
    }
    assert (marker.previous_version, marker.target_version, marker.claimed) == (
        "0.1.0",
        "0.2.0",
        True,
    )
    assert host.launched() == [
        f"server start-upgrade --attempt-id {marker.attempt_id} --target-version 0.2.0"
    ]


async def test_an_attempt_that_ended_before_the_first_look_was_started(host, start_api):
    result = json.dumps({**_RESULT, "attempt_id": "ID"})
    host.launch_with(
        f'echo \'{result}\' | sed "s/ID/$4/" > "$(dirname "$MARKER")/last-result.json"\n'
        'rm "$MARKER"'
    )
    reply = await _upgrade_as(await start_api(host.updates()), "owner", _API_MAJOR)
    assert reply["type"] == "server.upgrade_started"


async def test_a_supervisor_that_takes_over_after_a_failed_launch_counts(host, start_api):
    host.launch_with(f"{UpdateHost.TAKE_OVER}; exit 1")
    reply = await _upgrade_as(await start_api(host.updates()), "owner", _API_MAJOR)
    assert reply["type"] == "server.upgrade_started"


@pytest.mark.parametrize(
    ("launcher", "shown"),
    [
        (
            "echo 'error[upgrade_not_started]: systemd-run failed: no bus' >&2; exit 1",
            "systemd-run failed: no bus",
        ),
        ("echo 'ValueError: http://alice:hunter2@index.example' >&2; exit 1", "exit code 1"),
        ("exit 0", "did not take over"),
        ("exec sleep 20", "did not take over"),
    ],
)
async def test_an_upgrade_that_no_supervisor_takes_over_is_withdrawn(
    host, start_api, caplog, launcher, shown
):
    caplog.set_level(logging.DEBUG)
    host.launch_with(launcher)
    api = await start_api(host.updates(take_over_seconds=1.0))
    reply = await _upgrade_as(api, "owner", _API_MAJOR)
    assert (reply["type"], reply.get("code")) == ("error", "upgrade_not_started")
    assert shown in reply["message"]
    assert "nothing was installed" in reply["message"]
    assert "hunter2" not in json.dumps(reply) + caplog.text
    assert not (host.upgrade_directory / "in-progress.json").exists()
    assert len(host.launched()) == 1

    host.launch_with(UpdateHost.TAKE_OVER)
    assert (await _upgrade_as(api, "owner", _API_MAJOR))["type"] == "server.upgrade_started"


async def test_two_calls_at_the_same_moment_give_one_upgrade(host, start_api):
    api = await start_api(host.updates())
    replies = await asyncio.gather(*(_upgrade_as(api, "owner", _API_MAJOR) for _ in range(4)))
    started = [reply for reply in replies if reply["type"] == "server.upgrade_started"]
    refused = [reply.get("code") for reply in replies if reply["type"] == "error"]
    assert len(started) == 1
    assert refused == ["upgrade_in_progress"] * 3
    assert len(host.launched()) == 1


async def test_a_running_upgrade_refuses_a_second_one_until_its_deadline(host, start_api):
    api = await start_api(host.updates())
    create_upgrade_marker(host.upgrade_directory, "first", "0.2.0", "0.1.0")
    reply = await _upgrade_as(api, "owner", _API_MAJOR, confirm=True)
    assert reply.get("code") == "upgrade_in_progress"
    assert "upgrade" in reply["message"]
    assert _marker(host).attempt_id == "first"
    assert host.launched() == []

    (host.upgrade_directory / "in-progress.json").unlink()
    create_upgrade_marker(host.upgrade_directory, "dead", "0.2.0", "0.1.0", now=time.time() - 3600)
    assert (await _upgrade_as(api, "owner", _API_MAJOR))["type"] == "server.upgrade_started"


# --- who may upgrade ----------------------------------------------------------------------------


async def test_only_the_owner_in_person_may_upgrade(host, start_api):
    remote_api = await start_api(
        host.updates(),
        trust_loopback=False,
        owner_subject="owner-sub",
        allowed_accounts=frozenset({"other@example.com"}),
    )
    reply = await _upgrade_as(remote_api, "other", _API_MAJOR, confirm=True)
    _assert_refused(host, reply, "not_authorized")


async def test_an_addon_with_every_grant_is_refused(host, start_api):
    api = await start_api(host.updates())
    api._store.register_addon_identity(ADDON_EMAIL, "Branch Atlas")
    for capability in Capability:
        api._store.grant_addon_capability(ADDON_EMAIL, capability, GLOBAL_SCOPE, "")
    reply = await _upgrade_as(api, "addon", _API_MAJOR, confirm=True)
    _assert_refused(host, reply, "not_authorized")
    assert reply["reason"] == "owner_only_verb"


async def test_the_anonymous_session_is_refused_on_loopback(host, start_api):
    api = await start_api(host.updates(), no_auth=True)
    request = {**_REQUEST, "client_public_api_major": _API_MAJOR, "confirm": True}
    _assert_refused(host, await exchange(api, request), "not_authorized")


# --- what may be installed ----------------------------------------------------------------------


async def test_a_server_that_cannot_upgrade_says_why(host, start_api):
    host.register(False)
    api = await start_api(host.updates())
    check = await _send_as(api, "owner", {"type": "update.check"})
    reply = await _upgrade_as(api, "owner", _API_MAJOR)
    _assert_refused(host, reply, "upgrade_unavailable")
    assert reply["message"] == check["cannot_upgrade_message"]


async def test_a_switched_off_check_refuses_without_any_request(host, start_api):
    host.record.write_text('{"update_check": false}')
    host.site.requests.clear()
    reply = await _upgrade_as(await start_api(host.updates()), "owner", _API_MAJOR)
    _assert_refused(host, reply, "upgrade_unavailable")
    assert host.site.requests == []


async def test_an_api_without_an_update_check_refuses(host, start_api):
    reply = await _upgrade_as(await start_api(None), "owner", _API_MAJOR)
    _assert_refused(host, reply, "upgrade_unavailable")


@pytest.mark.parametrize("target", ["0.1.0", "0.3.0", "0.2.0 --index-url=http://evil", "", None])
async def test_only_the_version_the_check_found_can_be_the_target(host, start_api, target):
    api = await start_api(host.updates())
    reply = await _upgrade_as(api, "owner", _API_MAJOR, target_version=target)
    _assert_refused(host, reply, "target_not_newest")


async def test_another_api_major_is_refused(host, start_api):
    api = await start_api(host.updates())
    for client_major in (_API_MAJOR + 1, str(_API_MAJOR), None):
        reply = await _upgrade_as(api, "owner", client_major)
        _assert_refused(host, reply, "api_major_mismatch")


async def test_an_unknown_api_major_is_refused(host, start_api):
    host.serve_versions("0.1.0", "0.3.0")
    api = await start_api(host.updates())
    reply = await _upgrade_as(api, "owner", _API_MAJOR, target_version="0.3.0")
    _assert_refused(host, reply, "api_major_unknown")


# --- active runs --------------------------------------------------------------------------------


async def test_active_runs_are_named_until_the_owner_confirms(host, start_api):
    api = await start_api(host.updates())
    record = api._registry.register("/ws-a", ".artalized/pipelines/dev.yaml")
    # Two runs of one pipeline; the pipeline's own status is that of the last one to change it.
    first, second = start_run(api, record.id), start_run(api, record.id)
    api._registry.set_completed(record.id)
    for fields in ({}, {"confirm": False}, {"confirm": "false"}):
        assert await _upgrade_as(api, "owner", _API_MAJOR, **fields) == {
            "type": "server.upgrade_warning",
            "running_pipelines": [
                {
                    "run_id": run_id,
                    "pipeline_id": record.id,
                    "name": "dev",
                    "workspace_path": "/ws-a",
                }
                for run_id in (first, second)
            ],
        }
    assert host.launched() == []
    assert _marker(host) is None

    reply = await _upgrade_as(api, "owner", _API_MAJOR, confirm=True)
    assert reply["type"] == "server.upgrade_started"
    assert len(host.launched()) == 1


async def test_a_run_whose_row_is_being_written_is_named_too(host, start_api, tmp_path):
    """The run passed the gate before the upgrade was asked for, and its row comes after that."""
    api = await start_api(host.updates())
    (tmp_path / "dev.yaml").write_text("pipeline:\n  id: dev\n  nodes: {}\n")
    record = api._registry.register(str(tmp_path), "dev.yaml")
    store, writing, asked = api._run_monitor, threading.Event(), threading.Event()
    insert = store._insert_run_row

    def slow_insert(*arguments: object, **fields: object) -> tuple:
        writing.set()
        asked.wait(timeout=10)
        time.sleep(0.3)
        return insert(*arguments, **fields)

    def list_runs(*arguments: object) -> list[dict]:
        runs = list_active_runs(*arguments)
        asked.set()
        return runs

    store._insert_run_row = slow_insert
    list_active_runs = store.list_active_runs
    store.list_active_runs = list_runs
    start = asyncio.create_task(
        asyncio.to_thread(
            store.activate_for_trigger,
            pipeline_id=record.id,
            workspace_path=str(tmp_path),
            pipeline_config="dev.yaml",
            trigger_source="api",
        )
    )
    assert await asyncio.to_thread(writing.wait, 10)

    reply = await _upgrade_as(api, "owner", _API_MAJOR)

    run_id = await start
    assert reply["type"] == "server.upgrade_warning"
    assert [run["run_id"] for run in reply["running_pipelines"]] == [run_id]
    assert host.launched() == []
    assert _marker(host) is None


@pytest.mark.parametrize(
    ("status", "driven", "paused_node", "active"),
    [
        ("pending", False, False, True),
        ("running", False, False, True),
        ("running", False, True, False),
        ("running", True, True, True),
        # Frozen by a pause: its engine ends with the server, but not after a restart.
        ("paused", True, False, True),
        ("paused", False, False, False),
        # Between two attempts the retry has no row yet.
        ("failed", True, False, True),
        ("failed", False, False, False),
        ("completed", True, False, False),
        ("waiting", False, False, False),
    ],
)
async def test_only_a_run_that_the_restart_ends_is_active(
    start_api, status, driven, paused_node, active
):
    api = await start_api(None)
    record = api._registry.register("/ws-a", "dev.yaml")
    run_id = start_run(api, record.id, status)
    if paused_node:
        with api._run_monitor._connect() as conn:
            conn.execute(
                "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
                "VALUES ('node-run', ?, 'step', 'paused', '2026-12-24T10:00:00Z')",
                (run_id,),
            )
        api._run_monitor.create_paused_node_record(
            node_run_id="node-run",
            run_id=run_id,
            node_id="step",
            pid=1,
            inputs="{}",
            outputs=None,
            config="{}",
            run_state="{}",
            schema_version=1,
            paused_at="2026-12-24T10:00:00Z",
        )
    if driven:
        api._runner._active_attempt_chains.append(["an earlier attempt", run_id])
    assert api.has_active_runs() is active


# --- credentials --------------------------------------------------------------------------------


async def test_index_credentials_are_in_no_reply_log_line_or_argument(host, start_api, caplog):
    caplog.set_level(logging.DEBUG)
    address = host.site.base_url.removeprefix("http://")
    host.use_index(f"http://alice:hunter2@{address}/simple/?token=query-token")
    reply = await _upgrade_as(await start_api(host.updates()), "owner", _API_MAJOR)
    assert reply["type"] == "server.upgrade_started"
    assert not upgrade_plan_path(host.upgrade_directory, reply["attempt_id"]).exists()
    shown = json.dumps(reply) + caplog.text + "".join(host.launched())
    assert [secret for secret in ("alice", "hunter2", "query-token") if secret in shown] == []
