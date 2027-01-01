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

"""REQ-CLI-038: registering and deploying a pack declared from a git checkout.

`register_pack` acknowledges at once and registers in the background, moves the
checkout's pinned `ref` to its HEAD when the registration is clean, and refuses a
mismatched or dirty checkout before registering. `deploy_pack` moves the checkout
first and refuses while a run of the project is active.
"""

# ruff: noqa: F811

import asyncio
import json
import shutil
import subprocess
import threading
from pathlib import Path

import pytest

from artalized_server.pack_registration import (
    PackCheckoutError,
    PackRegistrationLog,
    PackRegistrationRunningError,
    move_checkout,
)
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    FakeWorkspaceDeployer,
    _add_project,
    _connect,
    _pack_pipeline_yaml,
    _send_recv,
    api,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="requires the git CLI")

PACK = "ref-pack"
_STALE_REF = "b" * 40


class _CheckoutDeployer(FakeWorkspaceDeployer):
    """A deployer whose install leaves a referenced pack alone and can be held open."""

    def __init__(self) -> None:
        super().__init__()
        self.release = threading.Event()
        self.release.set()

    def install_packs(self, path, pack_names):
        self.release.wait(timeout=10)
        return list(pack_names)


@pytest.fixture
def deployer():
    return _CheckoutDeployer()


def _git(checkout: Path, *arguments: str) -> str:
    completed = subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-C",
            str(checkout),
            *arguments,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _commit_pipeline(checkout: Path, body: str, message: str) -> str:
    pipelines = checkout / "pipelines"
    pipelines.mkdir(exist_ok=True)
    (pipelines / "flow.yaml").write_text(body)
    _git(checkout, "add", "-A")
    _git(checkout, "commit", "-q", "-m", message)
    return _git(checkout, "rev-parse", "HEAD")


def _declare(workspace: Path, checkout: Path) -> Path:
    declaration = workspace / ".artalized" / "dependencies.json"
    declaration.parent.mkdir(parents=True, exist_ok=True)
    declaration.write_text(
        json.dumps(
            {
                "packs": [
                    {"name": "other", "origin": "https://example.com/o.tgz", "sha256": "a" * 64},
                    {
                        "name": PACK,
                        "git": "https://example.com/ref-pack.git",
                        "ref": _STALE_REF,
                        "checkout": str(checkout),
                    },
                ]
            },
            indent=2,
        )
        + "\n"
    )
    return declaration


@pytest.fixture
def checkout(tmp_path):
    directory = tmp_path / "checkout"
    directory.mkdir()
    _git(directory, "init", "-q")
    (directory / "manifest.json").write_text(json.dumps({"name": PACK, "version": "1.0.0"}))
    _commit_pipeline(directory, _pack_pipeline_yaml("flow", PACK), "first")
    return directory


@pytest.fixture
def declared(tmp_path, checkout):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    return workspace, _declare(workspace, checkout)


async def _await_registration(ws, registration_id: str) -> dict:
    for _ in range(100):
        status = await _send_recv(
            ws, {"type": "pack_registration_status", "registration_id": registration_id}
        )
        if status.get("state") != "running":
            return status
        await asyncio.sleep(0.05)
    raise AssertionError("registration never finished")


async def test_register_acknowledges_while_running_then_pins_atomically_with_backup(
    api, deployer, declared, checkout
):
    workspace, declaration = declared
    head = _git(checkout, "rev-parse", "HEAD")
    deployer.release.clear()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        ack = await asyncio.wait_for(
            _send_recv(ws, {"type": "register_pack", "project_id": added["id"], "packs": [PACK]}),
            timeout=2,
        )
        assert ack["type"] == "pack_registration_accepted", ack
        running = await _send_recv(
            ws, {"type": "pack_registration_status", "registration_id": ack["registration_id"]}
        )
        assert running["state"] == "running"
        assert json.loads(declaration.read_text())["packs"][1]["ref"] == _STALE_REF

        deployer.release.set()
        finished = await _await_registration(ws, ack["registration_id"])

    assert finished["state"] == "succeeded", finished
    assert finished["pipelines"] == [f"{PACK}:flow.yaml"]
    assert finished["pinned"] == [{"pack": PACK, "previous": _STALE_REF, "ref": head}]
    pinned = json.loads(declaration.read_text())
    assert pinned["packs"][1]["ref"] == head
    assert pinned["packs"][0]["name"] == "other"
    backup = declaration.parent / f"dependencies.json.bak-{_STALE_REF}"
    assert json.loads(backup.read_text())["packs"][1]["ref"] == _STALE_REF
    assert [entry.name for entry in declaration.parent.iterdir()].count("dependencies.json") == 1
    assert not [p for p in declaration.parent.iterdir() if p.name.startswith(".dependencies")]


async def test_failed_registration_leaves_the_declaration_byte_identical(
    api, deployer, declared, checkout
):
    workspace, declaration = declared
    _commit_pipeline(checkout, "pipeline:\n  id: flow\n  nodes: {}\n", "broken")
    before = declaration.read_bytes()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        ack = await _send_recv(
            ws, {"type": "register_pack", "project_id": added["id"], "packs": [PACK]}
        )
        finished = await _await_registration(ws, ack["registration_id"])

    assert finished["state"] == "failed", finished
    assert finished["pipeline_errors"], finished
    assert finished["pinned"] == []
    assert declaration.read_bytes() == before


async def test_register_refuses_a_mismatched_or_dirty_checkout_before_registering(
    api, deployer, declared, checkout
):
    workspace, declaration = declared
    head = _git(checkout, "rev-parse", "HEAD")
    before = declaration.read_bytes()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        request = {"type": "register_pack", "project_id": added["id"], "packs": [PACK]}
        mismatch = await _send_recv(ws, {**request, "expected_ref": "c" * 40})
        (checkout / "manifest.json").write_text("{}")
        dirty = await _send_recv(ws, {**request, "expected_ref": head})

    assert mismatch["type"] == "error"
    for named in (_STALE_REF, "c" * 40, head, f"git -C {checkout} checkout --detach {'c' * 40}"):
        assert named in mismatch["message"]
    assert dirty["type"] == "error"
    assert "uncommitted changes" in dirty["message"]
    assert declaration.read_bytes() == before


async def test_deploy_refuses_during_an_active_run_then_moves_registers_and_pins(
    api, deployer, declared, checkout, monkeypatch
):
    workspace, declaration = declared
    first = _git(checkout, "rev-parse", "HEAD")
    second = _commit_pipeline(checkout, _pack_pipeline_yaml("flow", PACK) + "\n", "second")
    _git(checkout, "checkout", "-q", "--detach", first)
    active = [{"id": "run-1", "pipeline_id": "p", "status": "running"}]
    monkeypatch.setattr(
        api._run_monitor, "list_non_terminal_runs_for_project", lambda project_id: active
    )

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        request = {"type": "deploy_pack", "project_id": added["id"], "pack": PACK, "ref": second}
        refused = await _send_recv(ws, request)
        assert refused["type"] == "error" and "run-1" in refused["message"]
        assert _git(checkout, "rev-parse", "HEAD") == first
        assert json.loads(declaration.read_text())["packs"][1]["ref"] == _STALE_REF

        active.clear()
        ack = await _send_recv(ws, request)
        finished = await _await_registration(ws, ack["registration_id"])

    assert finished["state"] == "succeeded", finished
    assert finished["moved"] == {"previous": first, "new": second}
    assert finished["pinned"] == [{"pack": PACK, "previous": _STALE_REF, "ref": second}]
    assert json.loads(declaration.read_text())["packs"][1]["ref"] == second


def test_move_checkout_fetches_a_commit_the_checkout_does_not_hold(tmp_path, checkout):
    clone = tmp_path / "clone"
    _git(tmp_path, "clone", "-q", str(checkout), str(clone))
    merged_later = _commit_pipeline(checkout, _pack_pipeline_yaml("flow", PACK) + "\n", "second")

    assert move_checkout(clone, merged_later)["new"] == merged_later


async def test_an_overlapping_registration_of_the_same_pack_is_refused(
    api, deployer, declared, checkout
):
    """REQ-BUG-042: a deploy sent again joins no second registration and moves no checkout."""
    workspace, _declaration = declared
    first = _git(checkout, "rev-parse", "HEAD")
    second = _commit_pipeline(checkout, _pack_pipeline_yaml("flow", PACK) + "\n", "second")
    _git(checkout, "checkout", "-q", "--detach", first)
    deployer.release.clear()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        register = {"type": "register_pack", "project_id": added["id"], "packs": [PACK]}
        deploy = {"type": "deploy_pack", "project_id": added["id"], "pack": PACK, "ref": second}
        running = await _send_recv(ws, register)
        refusals = [
            await _send_recv(ws, deploy),
            await _send_recv(ws, register),
            await _send_recv(ws, {**register, "packs": []}),
        ]
        assert _git(checkout, "rev-parse", "HEAD") == first
        other_pack = await _send_recv(ws, {**register, "packs": ["other"]})

        deployer.release.set()
        await _await_registration(ws, running["registration_id"])
        await _await_registration(ws, other_pack["registration_id"])
        retried = await _send_recv(ws, deploy)
        finished = await _await_registration(ws, retried["registration_id"])

    for refusal in refusals:
        assert refusal["type"] == "error"
        assert refusal["code"] == "registration_running"
        assert running["registration_id"] in refusal["message"]
    assert other_pack["type"] == "pack_registration_accepted"
    assert finished["state"] == "succeeded", finished


def test_a_refused_request_gives_its_claim_up():
    registrations = PackRegistrationLog()
    with pytest.raises(PackCheckoutError):
        with registrations.claim("project", [PACK]):
            raise PackCheckoutError("dirty")

    with registrations.claim("project", [PACK]) as registration:
        with pytest.raises(PackRegistrationRunningError):
            with registrations.claim("project", [PACK]):
                pass
    assert registrations.get(registration.registration_id) is registration
