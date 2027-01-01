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

"""REQ-PIPELINE-109 AC-4 end to end: an audit patch is merged, installed and measured.

A real ``artalized_server`` process runs a pipeline of a generated pack on the mock binding. The
pack is generated from a throwaway repository with a bare remote (``fixtures/audit-patch-owner``).
A deep audit finds its script wrong, the audit patch is proven, and the real patch-integration
pipeline merges it into that repository. The pack is then regenerated and the pipeline runs again
under its new definition.

The patch-integration pipeline is copied from a acme-ops checkout that reads finding version
3: the one ``ARTALIZED_ACME_OPS_CHECKOUT`` names, else the one of
``.artalized/dependencies.json``. Without one the test is skipped.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest
import websockets

from artalized_server.repair_integration import REASON_SETTING_OFF
from tests.test_audit_patch_finding import OPS_CHECKOUT_VARIABLE, REPO_ROOT, ops_checkout_reading_3
from tests.test_deep_audit_e2e import _Demo, deploy_workspace, running_server

_BIN = Path(sys.executable).parent
_OWNER_FIXTURE = Path(__file__).parent / "fixtures" / "audit-patch-owner"
_OPS_CHECKOUT = ops_checkout_reading_3()
_MIN_SAMPLE = 2
_TIMEOUT_SECONDS = 120
_TERMINAL = ("completed", "failed", "cancelled", "incomplete")

_TARGET = "acme:pipelines/audit-patch-target.yaml"
_INTEGRATION = "acme-ops:pipelines/patch-integration.yaml"
_PIPELINES = (
    _TARGET,
    _INTEGRATION,
    "artalized:pipelines/run-auditor.yaml",
    "artalized:pipelines/audit-patch-author.yaml",
)
_SCRIPT = "audit_patch_total.py"
_WRONG_TOTAL, _RIGHT_TOTAL = "42", "50"
# The owner's suite runs the regression test that the integration adds, against the owner's source.
_OWNER_SUITE = (
    f'for test in tests/node_repair_regressions/*.py; do NODE_REPAIR_SCRIPT="$PWD/projection/'
    f'scripts/{_SCRIPT}" python3 -I "$test" || exit 1; done'
)

pytestmark = [
    pytest.mark.skipif(
        _OPS_CHECKOUT is None,
        reason=f"no acme-ops checkout reads finding version 3; set {OPS_CHECKOUT_VARIABLE}",
    ),
    pytest.mark.skipif(
        not all((_BIN / name).is_file() for name in ("artalized-mock-agent", "artalized")),
        reason="artalized-mock-agent and artalized are not installed beside the interpreter",
    ),
]


def _git(directory: Path, *arguments: str) -> str:
    identity = ["-c", "user.name=owner", "-c", "user.email=owner@example.invalid"]
    completed = subprocess.run(
        ["git", *identity, *arguments], cwd=directory, capture_output=True, text=True, check=False
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


def _make_owner(root: Path) -> Path:
    """The generator's repository, on ``main`` with a local bare remote."""
    owner, remote = root / "owner", root / "owner.git"
    shutil.copytree(_OWNER_FIXTURE, owner, ignore=shutil.ignore_patterns("__pycache__"))
    _git(root, "init", "--bare", "-b", "main", str(remote))
    _git(owner, "init", "-b", "main")
    _git(owner, "remote", "add", "origin", str(remote))
    _git(owner, "add", "-A")
    _git(owner, "commit", "-m", "chore: start the fixture owner")
    _git(owner, "push", "origin", "main")
    return owner


def _install_generated_pack(owner: Path, workspace: Path) -> Path:
    """Generate the pack from the owner's sources and install it over the previous one."""
    pack = workspace / ".artalized" / "packs" / "acme"
    shutil.rmtree(pack, ignore_errors=True)
    subprocess.run(
        [sys.executable, "tools/project_acme_pack.py", "--output", str(pack)],
        cwd=owner,
        env={**os.environ, "ARTALIZED_GENERATOR_WORKSPACE": str(workspace)},
        check=True,
    )
    return pack


def _install_patch_integration(workspace: Path) -> None:
    """Install the patch-integration pipeline as the checkout holds it.

    Its `roundtrip` node names the executable `acme`, which only a declared generating
    extension may do. The fixture pack is installed under the name that extension generates, and
    two sources of one pack are refused, so the copied manifest names another generated pack. It
    leaves out `config_sources`, whose resolver reads files of the whole extension.
    """
    pack = workspace / ".artalized" / "packs" / "acme-ops"
    pack.mkdir(parents=True)
    ignored = shutil.ignore_patterns("__pycache__")
    for directory in ("scripts", "schemas"):
        shutil.copytree(_OPS_CHECKOUT / directory, pack / directory, ignore=ignored)
    for directory in ("pipelines", "bindings"):
        (pack / directory).mkdir()
        for path in (_OPS_CHECKOUT / directory).glob("patch-integration.*"):
            shutil.copy(path, pack / directory)
    manifest = json.loads((_OPS_CHECKOUT / "manifest.json").read_text(encoding="utf-8"))
    manifest["generator"]["pack"] = "not-generated-here"
    manifest.pop("config_sources", None)
    (pack / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps({"packs": ["acme-ops"]}), encoding="utf-8"
    )


def _path_with_unused_acme(root: Path) -> str:
    """A PATH whose `acme` fails: only a fix to an upstream template may call it."""
    directory = root / "bin"
    directory.mkdir()
    command = directory / "acme"
    command.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    command.chmod(0o755)
    return f"{directory}{os.pathsep}{os.environ['PATH']}"


def _call(server: _Demo, message: dict, reply_type: str) -> dict:
    async def _round_trip() -> dict:
        async with websockets.connect(server.url) as connection:
            await connection.send(json.dumps(message))
            while True:
                reply = json.loads(await asyncio.wait_for(connection.recv(), _TIMEOUT_SECONDS))
                if reply.get("type") in (reply_type, "error"):
                    return reply

    reply = asyncio.run(_round_trip())
    assert reply["type"] == reply_type, reply
    return reply


def _wait_for(read: Callable[[], object], what: str) -> object:
    """The first value *read* returns that is not None."""
    deadline = time.monotonic() + _TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        value = read()
        if value is not None:
            return value
        time.sleep(0.3)
    raise AssertionError(f"timed out waiting for {what}")


def _run(server: _Demo, pipeline_config: str, inputs: dict) -> str:
    """Run a registered pipeline to its end, require that it completed and return the run id."""
    pipeline_id = server.query(
        "SELECT id FROM pipelines WHERE pipeline_config = ?", (pipeline_config,)
    )[0][0]
    run_id = _call(
        server,
        {"type": "trigger_pipeline", "pipeline_id": pipeline_id, "inputs": inputs},
        "pipeline_triggered",
    )["run_id"]

    def ended() -> tuple | None:
        row = server.query("SELECT status, failure_reason FROM runs WHERE id = ?", (run_id,))[0]
        return row if row[0] in _TERMINAL else None

    status, reason = _wait_for(ended, f"the run of {pipeline_config}")
    failed = server.query(
        "SELECT short_id, output_detail FROM node_runs WHERE run_id = ? AND status = 'failed'",
        (run_id,),
    )
    assert status == "completed", (reason, failed)
    return run_id


def _total(server: _Demo, run_id: str) -> tuple[str, str, str]:
    """The identity, definition hash and output of the audited node in a run."""
    identity, definition_hash, output = server.query(
        "SELECT node_identity, definition_hash, output FROM node_runs "
        "WHERE run_id = ? AND short_id = 'total'",
        (run_id,),
    )[0]
    return identity, definition_hash, output.strip()


def _audit_patch(server: _Demo, *arguments: str) -> dict:
    return json.loads(server.run([str(_BIN / "artalized"), "audit-patch", *arguments, "--json"]))


def _listed_patch(server: _Demo, deep_audit_id: str) -> dict:
    patches = _audit_patch(server, "list", "--deep-audit", deep_audit_id)["audit_patches"]
    assert len(patches) == 1, patches
    return patches[0]


def _plan_audit(server: _Demo, node_identity: str) -> dict:
    arguments = ("audit-patch-target", "--node", node_identity, "--json")
    return json.loads(server.deep_audit("plan", *arguments))["plan"]


def _judge(server: _Demo, node_identity: str) -> tuple[str, str]:
    """Deep-audit the node; return the audit's id and the verdict id of its correctness finding."""
    record = _plan_audit(server, node_identity)
    assert node_identity in [entry["node_identity"] for entry in record["plan"]["nodes"]]
    server.deep_audit("approve", record["id"])
    ended = server.wait_until_ended(record["id"])
    assert ended["status"] == "completed", ended["status_reason"]
    findings = [
        verdict
        for verdict in ended["verdicts"]
        if verdict["node_identity"] == node_identity and verdict["verdict"] == "finding"
    ]
    assert [verdict["scope"] for verdict in findings] == ["correctness"]
    return record["id"], findings[0]["verdict_id"]


def _prove(server: _Demo, deep_audit_id: str, verdict_id: str) -> dict:
    """Plan and approve the patch and return it as listed once its finding was offered."""
    plan = _audit_patch(server, "plan", deep_audit_id, "--finding", verdict_id)["plan"]
    server.run([str(_BIN / "artalized"), "audit-patch", "approve", plan["id"]])

    def settled() -> dict | None:
        listed = _listed_patch(server, deep_audit_id)
        offered = (listed["integration"] or {}).get("status") == "not_started"
        return listed if offered or listed["status"] in ("unproven", "not_patched") else None

    patch = _wait_for(settled, "the audit patch")
    assert patch["status"] == "proven", patch["reason"]
    return patch


def test_a_merged_and_installed_patch_is_a_new_definition_with_a_delta(tmp_path: Path) -> None:
    owner = _make_owner(tmp_path)
    workspace = deploy_workspace(tmp_path)
    shutil.copy(REPO_ROOT / "demo" / "llm_model_mapping.json", workspace / ".artalized")
    generator_input = workspace / ".acme" / "fragments" / "audit-patch-target.json"
    generator_input.parent.mkdir(parents=True)
    generator_input.write_text(json.dumps({"amounts": "12,30,8"}), encoding="utf-8")
    pack = _install_generated_pack(owner, workspace)
    _install_patch_integration(workspace)
    base = _git(owner, "rev-parse", "HEAD")

    # Patch integration writes the owning repository, which lies outside the workspace.
    settings = {"ARTALIZED_SANDBOX": "disabled", "PATH": _path_with_unused_acme(tmp_path)}
    with running_server(tmp_path, workspace, _MIN_SAMPLE, **settings) as server:
        server.register_pipelines(_PIPELINES)
        grant = ("--capability", "generated_executables", "--pack", "acme-ops")
        server.run([str(_BIN / "artalized"), "pack", "grant", *grant])
        judged_runs = [_run(server, _TARGET, {}) for _ in range(_MIN_SAMPLE)]
        identity, judged_hash, output = _total(server, judged_runs[-1])
        assert output == _WRONG_TOTAL
        deep_audit_id, verdict_id = _judge(server, identity)
        judged = _plan_audit(server, identity)["plan"]
        assert identity in [entry["node_identity"] for entry in judged["already_judged"]]

        patch = _prove(server, deep_audit_id, verdict_id)
        assert patch["integration"]["reason"] == REASON_SETTING_OFF
        integration_run = _run(
            server,
            _INTEGRATION,
            {
                "finding_path": patch["finding_path"],
                "state_db": str(server.db_path),
                "owner_repo_acme_ops": str(owner),
                "owner_branch_acme_ops": "main",
                "suite_command_acme_ops": _OWNER_SUITE,
            },
        )

        commit = _git(owner, "rev-parse", "HEAD")
        assert _git(owner, "rev-list", f"{base}..origin/main").split() == [commit]
        changed = _git(owner, "diff", "--name-only", base, commit).splitlines()
        assert f"projection/scripts/{_SCRIPT}" in changed
        assert [Path(name).parent.name for name in changed] == [
            "scripts",
            "node_repair_regressions",
        ]
        merged = _listed_patch(server, deep_audit_id)
        assert merged["integration"]["status"] == "merged"
        assert merged["integration"]["run_id"] == integration_run
        assert merged["integration"]["commit"] == commit
        assert merged["definitions"]["after_hash"] is None

        _install_generated_pack(owner, workspace)
        assert (pack / "scripts" / _SCRIPT).read_text(encoding="utf-8") == (
            owner / "projection" / "scripts" / _SCRIPT
        ).read_text(encoding="utf-8")
        _, fixed_hash, output = _total(server, _run(server, _TARGET, {}))
        assert output == _RIGHT_TOTAL
        assert fixed_hash != judged_hash
        replanned = _plan_audit(server, identity)["plan"]
        assert identity in [entry["node_identity"] for entry in replanned["nodes"]]
        assert identity not in [entry["node_identity"] for entry in replanned["already_judged"]]

        first = _listed_patch(server, deep_audit_id)["definitions"]
        assert (first["before_hash"], first["after_hash"]) == (judged_hash, fixed_hash)
        assert first["delta"] is None
        assert first["reason"]

        for _ in range(_MIN_SAMPLE - 1):
            _run(server, _TARGET, {})
        second = _listed_patch(server, deep_audit_id)["definitions"]
        assert (second["before_hash"], second["after_hash"]) == (judged_hash, fixed_hash)
        assert second["reason"] is None
        assert second["delta"] is not None
        assert second["before"]["execution_count"] == _MIN_SAMPLE
        assert second["after"]["execution_count"] == _MIN_SAMPLE
