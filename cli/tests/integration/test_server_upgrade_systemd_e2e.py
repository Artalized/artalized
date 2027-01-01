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

"""REQ-PLATFORM-081: a real registered server is upgraded, and rolled back when the upgrade fails.

The distribution is built at three versions and served from a loopback index. uv installs the first
into a throwaway tool directory, and a throwaway ``systemd --user`` unit runs it. The real
supervisor then upgrades it to the second version, and to a third one that changes the state store
and never answers.

Nothing of the operator is touched: the unit has a unique name and a runtime unit directory, and the
home, tool directory and uv cache are temporary. Third-party dependencies come from PyPI. The test is
skipped when no systemd user manager is reachable.
"""

import asyncio
import importlib.util
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import ModuleType

import pytest
import websockets

from artalized_cli.service.systemd import SystemdUserServiceManager
from artalized_cli.service.upgrade_launch import start_upgrade
from artalized_pipeline.upgrade_state import (
    LastUpgrade,
    UpgradeOutcome,
    create_upgrade_marker,
    read_last_upgrade,
    read_upgrade_in_progress,
)

from .systemd_harness import REPO_ROOT, free_port, main_pid, systemd_user_manager_available

_OLD, _NEW, _SILENT = "0.1.0", "0.1.1", "0.1.2"
_PIPELINE = "reference:pipelines/example-script.yaml"
#: Seconds. Much shorter than the default wait, and long enough for a first start on a busy machine.
_ANSWER_LIMIT = 30
_RUN_LIMIT = 60
_POLL_SECONDS = 0.2

#: Put before the server listens: the store is open and migrated, and nobody gets an answer.
_LISTEN = "        await self._api.start(self._host, self._port"
_CHANGE_STORE_AND_HANG = """\
        import sqlite3
        from pathlib import Path

        store = sqlite3.connect(Path.home() / ".artalized" / "state.db", timeout=30)
        store.execute("ALTER TABLE runs ADD COLUMN added_later TEXT NOT NULL DEFAULT 'migrated'")
        store.commit()
        store.close()
        await asyncio.Event().wait()
"""

#: Runs with the installed server's own interpreter, before the server starts.
_REGISTER_PIPELINE = """
import sys
from pathlib import Path
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore

workspace, database = sys.argv[1], Path(sys.argv[2])
RunMonitorStore(db_path=database)
store = SQLiteStateStore(db_path=database)
store.open()
try:
    print(ProjectRegistry(store).register("Upgrade", workspace).id)
    print(PipelineRegistry(store).register(workspace, sys.argv[3]).id)
finally:
    store.close()
"""


@pytest.fixture(scope="module", autouse=True)
def _systemd_user_manager() -> Iterator[None]:
    """Reach the user manager also from a session that does not name its runtime directory."""
    with pytest.MonkeyPatch.context() as patch:
        runtime_directory = Path(f"/run/user/{os.getuid()}")
        if "XDG_RUNTIME_DIR" not in os.environ and runtime_directory.is_dir():
            patch.setenv("XDG_RUNTIME_DIR", str(runtime_directory))
        if "XDG_RUNTIME_DIR" not in os.environ or not systemd_user_manager_available():
            pytest.skip("no reachable systemd user manager")
        yield


# --- the three versions ---------------------------------------------------------------------


def _load(path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(path.stem, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[path.stem] = module
    spec.loader.exec_module(module)
    return module


def _replace_once(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert text.count(old) == 1, f"{path} no longer holds {old!r} once"
    path.write_text(text.replace(old, new), encoding="utf-8")


def _build(version: str, root: Path) -> Path:
    """The wheel of this checkout as `version`, built from a copy."""
    checkout = root / version
    _load(REPO_ROOT / "tests/scripts/test_platform_dist.py")._copy_build_inputs(checkout)
    pyproject = checkout / "platform-dist" / "pyproject.toml"
    _replace_once(pyproject, f'\nversion = "{_checkout_version()}"\n', f'\nversion = "{version}"\n')
    if version == _SILENT:
        core = checkout / "server" / "artalized_server" / "core.py"
        _replace_once(core, _LISTEN, _CHANGE_STORE_AND_HANG + _LISTEN)
    built = subprocess.run(
        ["uv", "build", "--wheel", "--out-dir", str(checkout / "out")],
        cwd=pyproject.parent,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert built.returncode == 0, built.stderr
    return checkout / "out" / f"artalized-{version}-py3-none-any.whl"


def _checkout_version() -> str:
    text = (REPO_ROOT / "platform-dist" / "pyproject.toml").read_text(encoding="utf-8")
    return next(line.split('"')[1] for line in text.splitlines() if line.startswith("version = "))


@pytest.fixture(scope="module")
def wheels(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("builds")
    versions = (_OLD, _NEW, _SILENT)
    with ThreadPoolExecutor() as pool:
        return dict(zip(versions, pool.map(lambda version: _build(version, root), versions)))


# --- the registered server ------------------------------------------------------------------


class _Service:
    """The first version, installed from the index and running as a throwaway user unit."""

    def __init__(self, root: Path, index_url: str, publish: Callable[[str], object]) -> None:
        self.home = root / "home"
        self.workspace = root / "workspace"
        self.tools = root / "tools"
        self.port = free_port()
        self.state = self.home / ".artalized"
        self.record = self.state / "registered-service.json"
        self.database = self.state / "state.db"
        self.upgrades = self.state / "upgrade"
        self.unit = f"artalized-server-req-platform-081-{uuid.uuid4().hex[:8]}.service"
        self.manager = SystemdUserServiceManager(
            unit_dir=Path(os.environ["XDG_RUNTIME_DIR"]) / "systemd" / "user", unit_name=self.unit
        )
        self.attempts: list[str] = []
        self.publish = publish
        self._root = root
        self._index_url = index_url
        self.environ = {
            "PATH": os.environ["PATH"],
            "HOME": str(self.home),
            "UV_TOOL_DIR": str(self.tools),
            "UV_TOOL_BIN_DIR": str(root / "bin"),
            "UV_CACHE_DIR": str(root / "uv-cache"),
            "UV_PYTHON_DOWNLOADS": "never",
        }

    @property
    def prefix(self) -> Path:
        return self.tools / "artalized"

    def install(self) -> None:
        self.state.mkdir(parents=True)
        self.workspace.mkdir()
        interpreter = sys._base_executable  # type: ignore[attr-defined]
        self._run(
            ["uv", "tool", "install", f"artalized=={_OLD}", "--python", interpreter]
            + ["--index", f"artalized={self._index_url}"]
        )
        self.record.write_text(json.dumps({"port": self.port, "state_db_path": str(self.database)}))
        self.project_id, self.pipeline_id = self._run(
            [str(self.prefix / "bin" / "python"), "-c", _REGISTER_PIPELINE]
            + [str(self.workspace), str(self.database), _PIPELINE]
        ).split()
        launcher = self._root / "launch-server.sh"
        # The unit starts in the operator's home, and the server takes its state from its own.
        launcher.write_text(
            f'#!/bin/sh\nexport HOME="{self.home}"\ncd "{self.home}" || exit 1\n'
            f'exec "{self._root}/bin/artalized-server" --no-auth "$@"\n'
        )
        launcher.chmod(0o755)
        self.manager.install(str(launcher))
        _poll(f"version {_OLD} answers", lambda: self.running_version() == _OLD, _ANSWER_LIMIT)

    def _run(self, command: list[str]) -> str:
        done = subprocess.run(
            command, env=self.environ, cwd=self._root, capture_output=True, text=True, timeout=600
        )
        assert done.returncode == 0, f"{command}\n{done.stdout}\n{done.stderr}"
        return done.stdout

    def running_version(self) -> str | None:
        """The version the unit's own process recorded once it listened."""
        record = json.loads(self.record.read_text())
        return record.get("server_version") if record.get("server_pid") == self.pid() else None

    def pid(self) -> int:
        return main_pid(self.unit)

    def call(self, message: dict) -> dict:
        async def exchange() -> dict:
            async with websockets.connect(f"ws://127.0.0.1:{self.port}") as socket:
                await socket.send(json.dumps(message))
                return json.loads(await socket.recv())

        return asyncio.run(exchange())

    def run_pipeline(self) -> str:
        reply = self.call(
            {
                "type": "trigger_pipeline",
                "pipeline_id": self.pipeline_id,
                "binding_profile": "mock",
            }
        )
        assert reply["type"] == "pipeline_triggered", reply
        _poll("the run ends", lambda: self.run_status(reply["run_id"]) == "completed", _RUN_LIMIT)
        return reply["run_id"]

    def run_status(self, run_id: str) -> str:
        reply = self.call({"type": "runs.get", "run_id": run_id, "project_id": self.project_id})
        assert "run" in reply, reply
        return reply["run"]["status"]

    def upgrade(self, previous: str, target: str) -> LastUpgrade:
        """What `server.upgrade` does after its gates, for this unit instead of the real one."""
        attempt_id = uuid.uuid4().hex
        self.attempts.append(attempt_id)
        assert create_upgrade_marker(self.upgrades, attempt_id, target, previous)
        start_upgrade(
            self.manager,
            attempt_id,
            target,
            registered_record=self.record,
            prefix=self.prefix,
            environ=self.environ,
            limits={"wait": _ANSWER_LIMIT},
        )
        _poll(
            f"the upgrade to {target} ends",
            lambda: read_upgrade_in_progress(self.upgrades) is None,
            600,
        )
        result = read_last_upgrade(self.upgrades)
        assert result is not None and result.attempt_id == attempt_id
        return result

    def remove(self) -> None:
        for attempt_id in self.attempts:
            _systemctl("stop", f"artalized-upgrade-{attempt_id}.service")
        # A server that hangs would keep an orderly stop waiting.
        _systemctl("kill", "--signal=SIGKILL", self.unit)
        if self.manager.status().installed:
            self.manager.uninstall()
        _systemctl("reset-failed", self.unit)


def _systemctl(*arguments: str) -> None:
    subprocess.run(["systemctl", "--user", *arguments], capture_output=True, timeout=120)


def _poll(description: str, check: Callable[[], bool], limit: float) -> None:
    deadline = time.monotonic() + limit
    while not check():
        assert time.monotonic() < deadline, f"timed out waiting until {description}"
        time.sleep(_POLL_SECONDS)


@pytest.fixture
def service(
    tmp_path: Path, wheels: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> Iterator[_Service]:
    # `install` enables lingering for $USER; a throwaway unit must not change that account setting.
    monkeypatch.delenv("USER", raising=False)
    monkeypatch.delenv("LOGNAME", raising=False)
    publish_sinks = _load(REPO_ROOT / "scripts" / "publish_sinks.py")
    with publish_sinks.LocalHttpSink() as index:
        location = index.publish(tag="", title="", notes="", assets=[wheels[_OLD]])
        throwaway = _Service(
            tmp_path, location.index_url, lambda version: index.add_assets([wheels[version]])
        )
        try:
            throwaway.install()
            yield throwaway
        finally:
            throwaway.remove()
            for directory in (throwaway.home, throwaway.tools, tmp_path / "uv-cache"):
                shutil.rmtree(directory, ignore_errors=True)


# --- the test -------------------------------------------------------------------------------


def _columns_of_runs(database: Path) -> set[str]:
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        return {row[1] for row in connection.execute("PRAGMA table_info(runs)")}
    finally:
        connection.close()


def test_a_service_is_upgraded_and_put_back_on_the_store_a_silent_version_migrated(
    service: _Service,
) -> None:
    first_run = service.run_pipeline()
    first_pid = service.pid()

    service.publish(_NEW)
    upgraded = service.upgrade(_OLD, _NEW)

    # The supervisor restarted the service and was still there to record the result.
    assert (upgraded.outcome, upgraded.error) == (UpgradeOutcome.SUCCEEDED, None)
    assert service.running_version() == _NEW
    second_pid = service.pid()
    assert second_pid != first_pid
    assert service.run_status(first_run) == "completed"
    second_run = service.run_pipeline()

    service.publish(_SILENT)
    failed = service.upgrade(_NEW, _SILENT)

    assert (failed.outcome, failed.rollback_error) == (UpgradeOutcome.ROLLED_BACK, None)
    assert failed.error == f"version {_SILENT} did not answer within {_ANSWER_LIMIT} seconds"
    assert service.running_version() == _NEW
    assert service.pid() != second_pid
    assert "added_later" in _columns_of_runs(service.database), "the third version changed nothing"
    assert [service.run_status(run) for run in (first_run, second_run)] == ["completed"] * 2
    # The older version also writes to the store that it did not migrate itself.
    assert service.run_status(service.run_pipeline()) == "completed"
