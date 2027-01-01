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

"""``update.check`` over the WebSocket API (REQ-PLATFORM-081).

The replies of the real handler, against a loopback package index and platform manifest, feed
``artalized_server/wire_fixtures/update_check_wire.json``, which the client replays. Set
REGENERATE_UI_FIXTURES=1 to rewrite it; the default run fails when it has drifted from the wire.
"""

import asyncio
import json
import logging
import os
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

from artalized_pipeline.drained_process import DrainedProcess
from artalized_pipeline.update_check import UpdateCheck
from artalized_pipeline.upgrade_state import LastUpgrade, UpgradeOutcome
from artalized_server.api import WebSocketAPI
from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from artalized_server.server_updates import (
    ServerUpdates,
    _Findings,
    _render,
    runs_as_registered_service,
)
from artalized_server.wire_fixtures import WIRE_FIXTURE_DIR
from tests.update_host import (  # noqa: F401
    ADDON_EMAIL,
    REPO_ROOT,
    UpdateHost,
    exchange,
    host_fixture,
    start_api_fixture,
    write_command,
)

_FIXTURE_PATH = WIRE_FIXTURE_DIR / "update_check_wire.json"
_REQUEST = {"type": "update.check"}
_SECRETS = ("alice", "hunter2", "query-token")

_LAST_UPGRADE = {
    "attempt_id": "attempt-1",
    "previous_version": "0.1.0",
    "target_version": "0.2.0",
    "outcome": "rollback_failed",
    "error": "the new version did not answer within 120 seconds",
    "rollback_error": "the install command ended with exit code 1",
    "manual_steps": ["uv tool install --force artalized==0.1.0", "artalized server restart"],
    "finished_at": "2026-12-24T10:00:00Z",
}


async def _check_as(api: WebSocketAPI, token: str, **fields: object) -> dict:
    return await exchange(api, {"type": "auth", "id_token": token}, {**_REQUEST, **fields})


# --- the wire ---------------------------------------------------------------------------------


def _without_host_details(captured: dict, host: UpdateHost) -> dict:
    text = json.dumps(captured)
    return json.loads(text.replace(host.site.base_url, "https://index.example"))


async def test_the_wire_fixture_matches_the_real_replies(host: UpdateHost, start_api):
    api = await start_api(host.updates())
    remote_api = await start_api(
        host.updates(),
        trust_loopback=False,
        owner_subject="owner-sub",
        allowed_accounts=frozenset({"other@example.com"}),
    )
    captured = {
        "request": _REQUEST,
        "upgrade_available": await _check_as(api, "owner"),
        "not_owner": await _check_as(remote_api, "other"),
    }
    host.record_upgrade("last-result.json", _LAST_UPGRADE)
    captured["last_upgrade_failed"] = await _check_as(api, "owner")
    marker = {
        "attempt_id": "attempt-2",
        "previous_version": "0.1.0",
        "target_version": "0.2.0",
        "phase": "install",
        "deadline": time.time() + 600,
        "claimed": True,
    }
    host.record_upgrade("in-progress.json", marker)
    captured["upgrade_in_progress"] = await _check_as(api, "owner")
    for record in host.upgrade_directory.iterdir():
        record.unlink()
    host.serve_versions("0.1.0")
    captured["up_to_date"] = await _check_as(api, "owner")
    host.serve_versions("0.1.0", "0.3.0")
    captured["unknown_api_major"] = await _check_as(api, "owner")
    host.site.serve_status("/simple/artalized/", 503)
    captured["unavailable"] = await _check_as(api, "owner")
    host.serve_versions("0.1.0", "0.2.0")
    host.register(False)
    captured["not_registered"] = await _check_as(api, "owner")
    host.install_from_checkout()
    captured["checkout"] = await _check_as(api, "owner")
    host.record.write_text(json.dumps({"update_check": False}))
    captured["disabled"] = await _check_as(api, "owner")

    captured = _without_host_details(captured, host)
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(json.dumps(captured, indent=2) + "\n")
    assert captured["upgrade_available"]["can_upgrade"] is True
    assert captured["upgrade_available"]["newest_version"] == "0.2.0"
    assert str(host.root) not in json.dumps(captured)
    assert json.loads(_FIXTURE_PATH.read_text()) == captured


# --- who gets an answer, and who may upgrade ----------------------------------------------------


@pytest.mark.parametrize("scope", [GLOBAL_SCOPE, "some-project", None])
async def test_an_addon_needs_a_global_read_grant_and_never_may_upgrade(host, start_api, scope):
    api = await start_api(host.updates())
    api._store.register_addon_identity(ADDON_EMAIL, "Branch Atlas")
    if scope is not None:
        api._store.grant_addon_capability(ADDON_EMAIL, Capability.READ, scope, "")
    reply = await _check_as(api, "addon", project_id="some-project")
    if scope == GLOBAL_SCOPE:
        # The add-on connects over loopback, which counts as the owner for a person.
        assert (reply["check"], reply["newest_version"]) == ("ok", "0.2.0")
        assert (reply["can_upgrade"], reply["cannot_upgrade_reason"]) == (False, "not_owner")
    else:
        assert reply["code"] == "not_authorized"
        assert host.site.requests == []


async def test_the_anonymous_session_of_a_no_auth_server_may_not_upgrade(host, start_api):
    api = await start_api(host.updates(), no_auth=True)
    reply = await exchange(api, _REQUEST)
    assert reply["newest_version"] == "0.2.0"
    assert (reply["can_upgrade"], reply["cannot_upgrade_reason"]) == (False, "not_owner")


# --- the operator's setting -------------------------------------------------------------------


@pytest.mark.parametrize("content", ['{"update_check": false}', "{ not json"])
@pytest.mark.parametrize("file", ["workspace_settings", "record"])
async def test_a_switched_off_check_answers_without_any_request(host, start_api, file, content):
    getattr(host, file).write_text(content)
    host.record_upgrade("last-result.json", _LAST_UPGRADE)
    reply = await _check_as(await start_api(host.updates()), "owner")
    assert host.site.requests == []
    assert (reply["check"], reply["cannot_upgrade_reason"]) == ("disabled", "update_check_off")
    assert (reply["running_version"], reply["install_method"]) == ("0.1.0", "uv-tool")
    assert reply["manual_steps"]
    assert reply["last_upgrade"] == _LAST_UPGRADE


async def test_an_api_without_the_settings_files_refuses_the_check(start_api):
    reply = await _check_as(await start_api(None), "owner")
    assert (reply["type"], reply["code"]) == ("error", "update_check_not_configured")


async def test_a_pinned_server_reads_the_setting_of_its_workspace(
    tmp_path: Path, isolated_environment_snapshot: dict[str, str]
):
    """The real process: the files reach the check from the command line."""
    workspace = tmp_path / "workspace"
    (workspace / ".git").mkdir(parents=True)
    (workspace / ".git" / "HEAD").touch()
    (workspace / ".artalized").mkdir()
    (workspace / ".artalized" / "server.json").write_text('{"update_check": false}')
    arguments = ["--no-auth", "--port", "0", "--artalized-root", str(REPO_ROOT)]
    process = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            *arguments,
            "--config-dir",
            str(workspace),
        ],
        cwd=REPO_ROOT / "server",
        env=isolated_environment_snapshot,
    )
    try:
        line = process.wait_for_line("Artalized server running on", timeout=30)
        reply = await exchange(int(line.strip().rsplit(":", 1)[-1]), _REQUEST)
    finally:
        process.kill()
        process.wait(timeout=10)
    assert (reply["type"], reply["check"]) == ("update.check_ok", "disabled")


# --- credentials, waiting ---------------------------------------------------------------------


@pytest.mark.parametrize("status", [200, 401])
async def test_index_credentials_are_in_no_reply_and_no_log_line(host, start_api, caplog, status):
    caplog.set_level(logging.DEBUG)
    address = host.site.base_url.removeprefix("http://")
    host.use_index(f"http://alice:hunter2@{address}/simple/?token=query-token")
    if status != 200:
        host.site.serve_status("/simple/artalized/", status)
    reply = await _check_as(await start_api(host.updates()), "owner")
    assert reply["check"] == ("ok" if status == 200 else "unavailable")
    assert reply["manual_steps"]
    shown = json.dumps(reply) + caplog.text
    assert [secret for secret in _SECRETS if secret in shown] == []


async def test_callers_share_one_check_and_the_server_answers_others_meanwhile(host, start_api):
    release, started, calls = threading.Event(), threading.Event(), []

    def slow_check(running_version: str, **_options: object) -> UpdateCheck:
        calls.append(running_version)
        started.set()
        release.wait(timeout=20)
        return UpdateCheck(running_version)

    updates = ServerUpdates(
        running_version="0.1.0",
        settings_files=[host.record],
        upgrade_directory=host.upgrade_directory,
        command_directory=host.commands,
        check=slow_check,
    )
    api = await start_api(updates)
    checks = [asyncio.create_task(_check_as(api, "owner")) for _ in range(3)]
    try:
        assert await asyncio.to_thread(started.wait, 10)
        other = await exchange(api, {"type": "auth", "id_token": "owner"}, {"type": "server.info"})
        assert other["type"] == "server.info"
        await asyncio.sleep(0.3)
    finally:
        release.set()
    replies = await asyncio.gather(*checks)
    assert [reply["type"] for reply in replies] == ["update.check_ok"] * 3
    assert calls == ["0.1.0"]


def test_a_new_field_of_the_result_record_does_not_reach_the_public_reply(tmp_path):
    @dataclass(frozen=True)
    class _Extended(LastUpgrade):
        internal_detail: str = "not for clients"

    last = _Extended(
        "a1", "0.1.0", "0.2.0", UpgradeOutcome.SUCCEEDED, None, None, (), "2026-12-24T10:00:00Z"
    )
    reply = _render(_Findings(UpdateCheck("0.2.0"), None, last), may_upgrade=True)
    assert reply["last_upgrade"]["attempt_id"] == "a1"
    assert "internal_detail" not in reply["last_upgrade"]


# --- whether this process is the registered service ---------------------------------------------


@pytest.mark.parametrize(
    ("script", "expected"),
    [
        (
            '[ "$*" = "server registered-service --pid 42" ] && echo \'{"registered_service": true}\'',
            True,
        ),
        ("echo '{\"registered_service\": false}'", False),
        ('echo \'{"registered_service": "yes"}\'', False),
        ("echo '[]'", False),
        ("echo 'unknown action'", False),
        ("echo '{\"registered_service\": true}'; exit 2", False),
        ("exec sleep 20", False),
        (None, False),
    ],
)
def test_only_the_command_beside_the_interpreter_makes_it_the_registered_service(
    tmp_path, script, expected
):
    if script is not None:
        write_command(tmp_path, "artalized", script)
    assert runs_as_registered_service(42, tmp_path, timeout_seconds=1.0) is expected
