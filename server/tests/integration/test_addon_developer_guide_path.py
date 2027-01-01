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

"""The add-on developer guide, executed against a real running server.

``doc/addon-developer-guide.md`` promises a path: discover, register with a
manifest, authenticate with the issued credential, observe deny-by-default, be
granted, act, and survive revocation. This test drives exactly those envelopes
against a real in-process server over a real WebSocket, in guide order, so the
guide's instructions are verified by execution rather than narration. When this
test and the guide disagree, the guide is wrong.
"""

import asyncio
import json
import os
import subprocess
from pathlib import Path

import pytest
import requests
import websockets

from artalized_pipeline.worktree_lock import WorktreeLockStore
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.invocation_context import InvocationContext
from artalized_server.manifest import MANIFEST_VERSION
from artalized_server.projects import ProjectRegistry
from artalized_server.public_api import PUBLIC_API_MAJOR, PUBLIC_API_VERSION
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

ADDON = "branch-atlas"

REPO_ROOT = Path(__file__).resolve().parents[3]
CLI_PROJECT = REPO_ROOT / "cli"

# Generous: a cold checkout resolves the CLI's environment on first invocation.
CLI_TIMEOUT_SECONDS = 300

# ``-q`` silences uv's own environment-provisioning lines ("Using CPython ...",
# "Creating virtual environment at: ...", "Installed N packages in ...", and the
# "Failed to hardlink files" warning), which uv writes to stderr on a cold
# checkout. It does not touch the CLI's own stderr, so an assertion on an empty
# stderr measures the CLI alone rather than the process runner's noise.
CLI_COMMAND_PREFIX = ["uv", "run", "-q", "--project", str(CLI_PROJECT), "artalized"]

# The manifest the guide's step 2 writes for the worked example.
GUIDE_MANIFEST = {
    "manifest_version": MANIFEST_VERSION,
    "addon": ADDON,
    "name": "Branch Atlas",
    "version": "0.1.0",
    "description": "Git branch overview and integration control",
    "api_major": PUBLIC_API_MAJOR,
    "capabilities": [
        {"capability": "read", "scope": "*"},
        {"capability": "trigger", "scope": "*"},
    ],
}


class _OwnerVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "owner":
            return VerifiedIdentity(user_sub="owner-sub", email="owner@example.com")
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


@pytest.fixture
async def api(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    session_store = SessionStore(tmp_path / "sessions.db")
    session_store.open()
    registry = PipelineRegistry(store)
    run_monitor = RunMonitorStore(db_path=tmp_path / "state.db")
    api = WebSocketAPI(
        registry,
        store,
        PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None),
        ProjectRegistry(store),
        _NoopDeployer(),
        run_monitor,
        artalized_root=tmp_path,
        verifier=_OwnerVerifier(),
        session_store=session_store,
        worktree_lock_store=WorktreeLockStore(tmp_path / "state.db"),
    )
    api.run_monitor_for_tests = run_monitor
    await api.start(host="127.0.0.1", port=0)
    yield api
    await api.stop()


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _next_of_type(ws, frame_type: str, passed_over: list[dict]) -> dict:
    """Return the next frame of *frame_type*, keeping the frames that arrive before it."""
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if frame["type"] == frame_type:
            return frame
        passed_over.append(frame)


async def _connect(api: WebSocketAPI):
    return await websockets.connect(f"ws://127.0.0.1:{_port(api)}")


def _cli_environment(home: Path, server_url: str) -> dict[str, str]:
    """Environment for the CLI subprocess: its own home, this test's server, the real uv caches.

    The CLI reads ``$HOME/.artalized/config.toml``, so HOME points at the
    fixture's directory. That file alone does not pin the server: an ambient
    ``.artalized/dev.json`` in any git workspace above the fixture's directory
    outranks it, so ``ARTALIZED_SERVER_URL`` -- the CLI's highest-precedence
    override -- names the server this test started, and the command sees only
    that one.
    uv locates its cache and settings through the XDG variables, which are
    pinned to the invoking user's real locations first — otherwise redirecting
    HOME would force a cold re-resolution of the client environment on every
    run. ``VIRTUAL_ENV`` is dropped because pytest runs inside the server's
    environment, and uv warns on stderr when it does not match the project it
    is asked to run.
    """
    environment = dict(os.environ)
    environment.pop("VIRTUAL_ENV", None)
    real_home = environment.get("HOME", "")
    if real_home:
        environment.setdefault("XDG_CACHE_HOME", str(Path(real_home) / ".cache"))
        environment.setdefault("XDG_CONFIG_HOME", str(Path(real_home) / ".config"))
    environment["HOME"] = str(home)
    environment["ARTALIZED_SERVER_URL"] = server_url
    return environment


async def _run_guide_registration(
    api: WebSocketAPI,
    session_token: str,
    home: Path,
    manifest: dict,
) -> subprocess.CompletedProcess:
    """Run the guide's registration command and return the raw process result.

    The command runs as a subprocess — the published console script, reading a
    config file from the path the CLI reads it from — rather than by importing
    the client package. That keeps the layering the rest of the tree keeps: the
    CLI is a consumer of the server, so the server's suite must not carry it as
    a dependency. It also verifies the literal command the guide prints,
    argument parsing and console-script entry point included, instead of an
    in-process approximation of it.

    The result is returned unjudged so both the accepted and the refused
    registration are driven through one identical invocation path.

    The subprocess runs from ``home`` rather than the repository root. The CLI
    resolves its server by walking up from the invocation directory for a
    ``.artalized/dev.json`` (which outranks ``config.toml``, so that a stale
    per-user config never shadows the live dev server), and this repository
    carries such a file whenever a dev server is running. Invoking from the
    fixture's own directory -- which is what an add-on developer's working
    directory is, in the guide's scenario -- keeps the test measuring the
    server it started rather than whatever server happens to be up on the
    developer's machine. ``uv`` is told the project by absolute path, so it is
    indifferent to the working directory.
    """
    config_directory = home / ".artalized"
    config_directory.mkdir(parents=True, exist_ok=True)
    (config_directory / "config.toml").write_text(
        f'[server]\nurl = "ws://127.0.0.1:{_port(api)}"\n\n'
        f'[auth]\nsession_token = "{session_token}"\n',
        encoding="utf-8",
    )
    manifest_path = home / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return await asyncio.to_thread(
        subprocess.run,
        [
            *CLI_COMMAND_PREFIX,
            "addon",
            "register",
            ADDON,
            "--label",
            "Branch Atlas",
            "--manifest",
            str(manifest_path),
            "--json",
        ],
        capture_output=True,
        text=True,
        timeout=CLI_TIMEOUT_SECONDS,
        env=_cli_environment(home, f"ws://127.0.0.1:{_port(api)}"),
        cwd=str(home),
    )


async def _register_via_cli(api: WebSocketAPI, session_token: str, home: Path) -> dict:
    """Run the guide's registration command and return the profile it emits."""
    completed = await _run_guide_registration(api, session_token, home, GUIDE_MANIFEST)
    assert completed.returncode == 0, completed.stderr
    assert completed.stderr == ""
    return json.loads(completed.stdout)


async def test_the_developer_guide_path_end_to_end(api, tmp_path):
    # Step 3 (discovery): GET /api before any credential; the client applies
    # its major-match rule here and only proceeds on a match.
    discovery = await asyncio.to_thread(
        requests.get, f"http://127.0.0.1:{_port(api)}/api", timeout=5
    )
    assert discovery.status_code == 200
    document = discovery.json()
    assert document["public_api_version"] == PUBLIC_API_VERSION
    assert document["public_api_major"] == PUBLIC_API_MAJOR
    assert document["authentication"]["addon"] == "registration-token"

    # Step 4 (register with the manifest, as the operator): the guide's own CLI
    # command, run against this server, produces the connection profile the
    # add-on is configured from. The credential the rest of the path uses is
    # read out of that profile -- exactly as an add-on reads it.
    owner = await _connect(api)
    auth_ok = await _send_recv(owner, {"type": "auth", "id_token": "owner"})
    assert auth_ok["type"] == "auth_ok"
    profile = await _register_via_cli(api, auth_ok["session_token"], tmp_path / "operator-home")
    assert profile["profile_version"] == 1
    assert profile["addon"] == ADDON
    assert profile["label"] == "Branch Atlas"
    assert profile["endpoint"] == f"ws://127.0.0.1:{_port(api)}"
    assert profile["public_api_version"] == PUBLIC_API_VERSION
    assert profile["public_api_major"] == PUBLIC_API_MAJOR
    credential = profile["credential"]
    assert credential

    # The stored manifest is deliberately not part of the profile: it is the
    # add-on's own declaration, readable back through list_addons.
    assert "manifest" not in profile
    listed = await _send_recv(owner, {"type": "list_addons"})
    assert any(entry["identity"] == ADDON for entry in listed["addons"])

    # Step 5 (connect non-interactively, observe deny-by-default): the
    # credential proves identity, not permission.
    addon = await _connect(api)
    addon_auth = await _send_recv(addon, {"type": "auth", "addon_token": credential})
    assert addon_auth["type"] == "auth_ok"
    assert addon_auth["user_id"] == f"addon:{ADDON}"
    assert addon_auth["principal"] == "addon"
    denied = await _send_recv(addon, {"type": "list_projects"})
    assert denied["type"] == "error"
    assert denied["code"] == "not_authorized"
    assert denied["reason"] == "capability_not_granted"

    # Step 6 (review, then grant explicitly): the operator sees the declared
    # request next to the (empty) grants, then grants read on every workspace.
    review = await _send_recv(owner, {"type": "list_addon_grants", "identity": ADDON})
    assert review["grants"] == []
    assert {"capability": "read", "scope": "*", "pack": None} in review["declared_not_granted"]
    granted = await _send_recv(
        owner,
        {
            "type": "addon_grant_add",
            "identity": ADDON,
            "capability": "read",
            "scope": "*",
        },
    )
    assert granted["type"] == "addon_grant_added"

    # The grant admits the very next request on the same open connection...
    allowed = await _send_recv(addon, {"type": "list_projects"})
    assert allowed["type"] == "projects_list"

    # Worktree occupancy (REQ-PLATFORM-058): the same `read` grant reaches
    # worktrees.list and the project-scoped worktree_lock_changed frame.
    workspace = (tmp_path / "atlas-workspace").resolve()
    worktree = workspace / ".worktrees" / "feature"
    worktree.mkdir(parents=True)
    project = api._project_registry.register("atlas", str(workspace))
    record = api._registry.register(str(workspace), "atlas-flow.yaml", max_retries=0)
    monitor = api.run_monitor_for_tests
    branch = monitor.get_or_create_branch(record.id, "main")
    snapshot_id = monitor.save_dag_snapshot(record.id, [], [])
    run = monitor.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
        invocation_context=InvocationContext(
            cwd=str(worktree), worktree=str(worktree), exec_cwd=str(worktree)
        ).to_json(),
    )
    monitor.transition_run(run["id"], "running")
    subscribed = await _send_recv(
        addon, {"type": "runs.subscribe", "scope": "project", "scope_id": project.id}
    )
    assert subscribed["type"] == "runs_subscribed"
    # The poll loop pushes to this subscriber at any moment, so a push can precede a reply.
    pushes: list[dict] = []
    await addon.send(json.dumps({"type": "worktrees.list", "project_id": project.id}))
    empty = await _next_of_type(addon, "worktrees_list", pushes)
    assert empty == {"type": "worktrees_list", "project_id": project.id, "worktrees": []}
    api._worktree_lock_store.acquire(str(worktree), run["id"])
    await api.notify_worktree_lock_change(
        {
            "change": "acquired",
            "worktree_path": str(worktree),
            "run_id": run["id"],
            "pipeline_id": record.id,
            "previous_run_id": None,
        }
    )
    pushed = await _next_of_type(addon, "worktree_lock_changed", pushes)
    assert pushed["change"] == "acquired"
    assert pushed["run_id"] == run["id"]
    await addon.send(json.dumps({"type": "worktrees.list", "project_id": project.id}))
    held = await _next_of_type(addon, "worktrees_list", pushes)
    assert [entry["run_id"] for entry in held["worktrees"]] == [run["id"]]

    # Lines of work (REQ-PLATFORM-059): the same grant reaches lines.list and the
    # project-scoped line_of_work_changed frame. The seeded run has no pack
    # declaration, so it forms a single-run line.
    await addon.send(json.dumps({"type": "lines.list", "project_id": project.id}))
    lines = await _next_of_type(addon, "lines_list", pushes)
    assert [line["line_id"] for line in lines["lines"]] == [f"run:{run['id']}"]
    line_frame = next((f for f in pushes if f["type"] == "line_of_work_changed"), None)
    if line_frame is None:
        line_frame = await _next_of_type(addon, "line_of_work_changed", pushes)
    assert line_frame["project_id"] == project.id
    assert line_frame["line"]["line_id"] == f"run:{run['id']}"

    # ...while a capability that was declared but never granted stays denied.
    await addon.send(json.dumps({"type": "trigger_pipeline", "pipeline_id": "any"}))
    still_denied = await _next_of_type(addon, "error", pushes)
    assert still_denied["code"] == "not_authorized"

    # Step 7 (revocation): the credential is revocable independently of the
    # registration, and it bites on the add-on's very next request.
    revoked = await _send_recv(owner, {"type": "addon_credential_revoke", "identity": ADDON})
    assert revoked["type"] == "addon_credential_revoked"
    assert revoked["revoked"] is True
    with pytest.raises(websockets.exceptions.ConnectionClosed):
        await _send_recv(addon, {"type": "list_projects"})

    # The revoked credential is terminal: it does not authenticate again, and
    # the client must not retry it.
    retry = await _connect(api)
    retry_auth = await _send_recv(retry, {"type": "auth", "addon_token": credential})
    await retry.close()
    assert retry_auth["type"] == "auth_error"
    assert retry_auth["code"] == "invalid_addon_credential"

    # The registration survived: re-registering (rotation) issues a fresh
    # credential that authenticates, with the stored manifest intact.
    rotated = await _send_recv(
        owner,
        {
            "type": "addon_register",
            "identity": ADDON,
            "label": "Branch Atlas",
        },
    )
    assert rotated["type"] == "addon_registered"
    assert rotated["manifest"]["capabilities"] == GUIDE_MANIFEST["capabilities"]
    fresh = await _connect(api)
    fresh_auth = await _send_recv(fresh, {"type": "auth", "addon_token": rotated["credential"]})
    await fresh.close()
    assert fresh_auth["type"] == "auth_ok"
    await owner.close()


async def test_a_major_mismatch_fails_closed_at_registration(api):
    # Step 8's porting rule enforced server-side: a manifest pinning a major
    # the server does not serve is refused with a structured error.
    owner = await _connect(api)
    await _send_recv(owner, {"type": "auth", "id_token": "owner"})
    manifest = dict(GUIDE_MANIFEST, api_major=PUBLIC_API_MAJOR + 1)
    response = await _send_recv(
        owner,
        {
            "type": "addon_register",
            "identity": ADDON,
            "manifest": manifest,
        },
    )
    await owner.close()
    assert response["type"] == "error"
    assert response["code"] == "incompatible_api_major"


async def test_a_refused_registration_writes_the_diagnostic_to_stderr(api, tmp_path):
    """A refusal leaves stdout empty and puts the error envelope on stderr.

    This is the same command the guide prints, through the same invocation path
    the success case uses, refused by the server for the reason the test above
    asserts. It is what makes ``_register_via_cli``'s ``stderr == ""`` a real
    assertion rather than a vacuous one: the two cases differ only in the
    manifest, so that assertion demonstrably fails the moment this command
    writes a diagnostic. It also holds the AC-006 shape end to end -- a consumer
    redirecting stdout gets zero bytes to parse when the registration is
    refused, never a partial document.
    """
    owner = await _connect(api)
    auth_ok = await _send_recv(owner, {"type": "auth", "id_token": "owner"})
    await owner.close()
    completed = await _run_guide_registration(
        api,
        auth_ok["session_token"],
        tmp_path / "refused-home",
        dict(GUIDE_MANIFEST, api_major=PUBLIC_API_MAJOR + 1),
    )
    assert completed.returncode != 0
    assert completed.stdout == ""
    assert "error[incompatible_api_major]" in completed.stderr
