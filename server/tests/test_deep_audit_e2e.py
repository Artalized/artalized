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

"""REQ-PIPELINE-152 end to end: the deep-audit walkthrough of doc/demo.md on the mock binding.

Starts a real ``artalized_server`` process -- real runner, real engine, the scripted mock
binding -- records history with the demo's own seeding script and drives the real ``artalized``
command through plan, approve and show, so nothing between the command line and the stored
verdicts is a test double.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.drained_process import DrainedProcess
from artalized_server.projects import ProjectRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore

_REPO_ROOT = Path(__file__).resolve().parents[2]
_BIN = Path(sys.executable).parent
_TARGET = ".artalized/pipelines/deep-audit-target.yaml"
_RETRY = ".artalized/pipelines/bounded-retry.yaml"
_RUN_AUDITOR = "artalized:pipelines/run-auditor.yaml"

# The extension sandbox only exposes the interpreter's own environment, so the mock agent must sit
# beside the interpreter running the server.
pytestmark = pytest.mark.skipif(
    not all((_BIN / name).is_file() for name in ("artalized-mock-agent", "artalized")),
    reason="artalized-mock-agent and artalized are not installed beside the interpreter",
)


class _Demo:
    """A running server on a demo workspace, and the ``artalized`` command pointed at it."""

    def __init__(self, workspace: Path, port: int, environment: dict[str, str]) -> None:
        self.workspace = workspace
        self.url = f"ws://127.0.0.1:{port}"
        self.db_path = workspace / ".artalized" / "state.db"
        self._environment = {**environment, "ARTALIZED_SERVER_URL": self.url}

    def query(self, sql: str, parameters: tuple = ()) -> list[tuple]:
        connection = sqlite3.connect(str(self.db_path))
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    def run(self, command: list[str]) -> str:
        completed = subprocess.run(
            command,
            cwd=self.workspace,
            env=self._environment,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
        assert completed.returncode == 0, completed.stdout + completed.stderr
        return completed.stdout

    def deep_audit(self, *arguments: str) -> str:
        return self.run([str(_BIN / "artalized"), "deep-audit", *arguments])

    def register_pipelines(self, configs: Iterable[str]) -> None:
        """Register over the API, as ``demo/register.sh`` does, so the DAG snapshots exist."""

        async def _register() -> None:
            async with websockets.connect(self.url) as connection:
                for config in configs:
                    message = {
                        "type": "register_pipeline",
                        "workspace": str(self.workspace),
                        "pipeline_config": config,
                    }
                    await connection.send(json.dumps(message))
                    response = json.loads(await connection.recv())
                    assert response["type"] == "pipeline_registered", response

        asyncio.run(_register())

    def seed_history(self, *arguments: str) -> None:
        script = _REPO_ROOT / "demo" / "scripts" / "seed_audit_history.py"
        self.run(
            [
                sys.executable,
                str(script),
                "--url",
                self.url,
                "--workspace",
                str(self.workspace),
                "--db",
                str(self.db_path),
                *arguments,
            ]
        )

    def wait_until_ended(self, plan_id: str) -> dict:
        deadline = time.monotonic() + 120
        record: dict = {}
        while time.monotonic() < deadline:
            record = json.loads(self.deep_audit("show", plan_id, "--json"))["deep_audit"]
            if record["status"] in ("completed", "failed"):
                return record
            time.sleep(0.5)
        raise AssertionError(f"the deep audit did not end: {record.get('status')}")


def install_demo_assets(workspace: Path, pipelines: Iterable[str]) -> None:
    """Copy what ``demo/setup.sh`` copies for the named demo pipelines."""
    demo = _REPO_ROOT / "demo"
    artalized = workspace / ".artalized"
    (artalized / "pipelines").mkdir(exist_ok=True)
    shutil.copy(demo / "llm_model_mapping.json", artalized / "llm_model_mapping.json")
    shutil.copytree(demo / "nodes", artalized / "nodes", dirs_exist_ok=True)
    for name in pipelines:
        shutil.copy(demo / "pipelines" / name, artalized / "pipelines" / name)
    for source, target in (
        (demo / "mock-workflows", artalized / "mock-workflows"),
        (demo / "bindings", artalized / "bindings"),
        (demo / "contracts", artalized / "contracts"),
        (demo / "scripts", workspace / "demo" / "scripts"),
    ):
        target.mkdir(parents=True, exist_ok=True)
        for path in source.iterdir():
            if path.is_file():
                shutil.copy(path, target / path.name)


def _register_project(workspace: Path) -> None:
    db_path = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        ProjectRegistry(store).register("Deep Audit E2E", str(workspace))
    finally:
        store.close()


def deploy_workspace(root: Path) -> Path:
    """A fresh git workspace below *root* with the platform deployed into it."""
    workspace = root / "workspace"
    workspace.mkdir()
    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    subprocess.run(
        [str(_BIN / "artalized-engine"), "deploy", str(workspace)], capture_output=True, check=True
    )
    return workspace


def start_demo(root: Path, analytics_min_sample: int) -> Iterator[_Demo]:
    """Start a server on a fresh demo workspace with recorded ``deep-audit-target`` history."""
    workspace = deploy_workspace(root)
    install_demo_assets(
        workspace, ("deep-audit-target.yaml", "sub-validate.yaml", "bounded-retry.yaml")
    )
    # A run whose steps may need the assistant is refused without a login, also when its spend cap
    # keeps every session from starting. The login is a fake one: no test here reaches Claude.
    login = root / "claude" / ".credentials.json"
    login.parent.mkdir()
    login.write_text('{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}', encoding="utf-8")
    with running_server(
        root, workspace, analytics_min_sample, CLAUDE_CONFIG_DIR=str(login.parent)
    ) as demo:
        demo.register_pipelines((_TARGET, _RETRY, _RUN_AUDITOR))
        demo.seed_history(
            "--pipeline-config",
            "deep-audit-target.yaml",
            "--pipeline-audit-config",
            "bounded-retry.yaml",
        )
        yield demo


@contextmanager
def running_server(
    root: Path, workspace: Path, analytics_min_sample: int, **settings: str
) -> Iterator[_Demo]:
    """A server on *workspace*, registered as a project; *settings* are added to its environment."""
    home = root / "home"
    (home / ".artalized").mkdir(parents=True)
    (home / ".artalized" / "config.toml").write_text(
        f"[server]\nanalytics_min_sample = {analytics_min_sample}\n", encoding="utf-8"
    )
    _register_project(workspace)
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("ARTALIZED_") and key != "PYTHONPATH"
    }
    environment.update({"HOME": str(home), **settings})
    server = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(workspace / ".artalized" / "state.db"),
            "--config-dir",
            str(workspace),
        ],
        cwd=_REPO_ROOT,
        env=environment,
    )
    try:
        line = server.wait_for_line("Artalized server running on", timeout=60)
        yield _Demo(workspace, int(line.strip().rsplit(":", 1)[-1]), environment)
    finally:
        server.stop()


@pytest.fixture(scope="module")
def demo(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Demo]:
    yield from start_demo(tmp_path_factory.mktemp("deep-audit-e2e"), analytics_min_sample=2)


def _identity(node: str) -> str:
    return f"workspace:deep-audit-target/{node}"


def _plan(demo: _Demo, *arguments: str) -> dict:
    return json.loads(demo.deep_audit("plan", *arguments, "--json"))["plan"]


def _auditor_runs(demo: _Demo) -> int:
    return demo.query(
        "SELECT COUNT(*) FROM runs r JOIN pipelines p ON p.id = r.pipeline_id "
        "WHERE p.pipeline_config = ?",
        (_RUN_AUDITOR,),
    )[0][0]


def test_plan_approve_and_show_place_one_finding_per_scope(demo: _Demo) -> None:
    nodes = [_identity(name) for name in ("draft", "check/check", "deploy", "announce")]
    before = _auditor_runs(demo)
    record = _plan(demo, "deep-audit-target", *(a for node in nodes for a in ("--node", node)))
    planned = {item["node_identity"]: item for item in record["plan"]["nodes"]}

    assert list(planned) == nodes
    assert [source["path"] for source in planned[_identity("deploy")]["sources"]] == [
        "demo/scripts/deploy_needs_recovery.py"
    ]
    assert [source["path"] for source in planned[_identity("check/check")]["sources"]] == [
        "demo/scripts/validate.py"
    ]
    assert _auditor_runs(demo) == before

    demo.deep_audit("approve", record["id"], "--drop", _identity("announce"))
    ended = demo.wait_until_ended(record["id"])

    assert ended["status"] == "completed", ended["status_reason"]
    assert _auditor_runs(demo) == before + 1
    findings = {
        verdict["scope"]: verdict["node_identity"]
        for verdict in ended["verdicts"]
        if verdict["verdict"] == "finding"
    }
    assert findings == {
        "intent": _identity("draft"),
        "correctness": _identity("check/check"),
        "efficiency": _identity("draft"),
        "fit": _identity("draft"),
        "robustness": _identity("deploy"),
    }
    assert ended["not_covered"] == [
        {"node_identity": _identity("announce"), "reason": "dropped at approval"}
    ]
    assert ended["measured_tokens"] is None

    again = _plan(demo, "deep-audit-target", "--node", _identity("draft"))
    assert again["plan"]["nodes"] == []
    assert [entry["node_identity"] for entry in again["plan"]["already_judged"]] == [
        _identity("draft")
    ]

    draft = _identity("draft")
    requested = _plan(demo, "deep-audit-target", "--node", draft, "--rejudge", draft)
    demo.deep_audit("approve", requested["id"])
    rejudged = demo.wait_until_ended(requested["id"])

    assert rejudged["status"] == "completed", rejudged["status_reason"]
    assert len(rejudged["verdicts"]) == 5


def test_suspects_are_planned_and_a_cap_below_the_estimate_starts_no_session(demo: _Demo) -> None:
    record = _plan(demo, "bounded-retry", "--suspects")
    suspects = [item["node_identity"] for item in record["plan"]["nodes"]]
    assert suspects == ["workspace:bounded-retry/validate"]

    demo.deep_audit("approve", record["id"], "--cap", "1")
    ended = demo.wait_until_ended(record["id"])

    assert ended["status"] == "completed", ended["status_reason"]
    assert ended["costs"] == []
    assert ended["verdicts"] == []
    assert [entry["node_identity"] for entry in ended["not_covered"]] == suspects
    assert "spend cap reached" in ended["not_covered"][0]["reason"]
