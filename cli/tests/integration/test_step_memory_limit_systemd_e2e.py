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

"""REQ-BUG-041 AC-003: a step ended for its memory leaves the server and other runs alone.

A real server runs under the unit text `artalized server install` writes, because only there can
systemd stop the server after the kernel ended one of its steps. The unit has a unique name, lives
in the runtime unit directory and is removed afterwards; a throwaway ``HOME`` keeps the server's
state out of the real one.
"""

import asyncio
import json
import os
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import websockets

from artalized_cli.service.environment import ServiceEnvironment
from artalized_cli.service.systemd import SystemdUserServiceManager

from .systemd_harness import (
    free_port,
    main_pid,
    server_python,
    systemd_user_manager_available,
    wait_until_serving,
    write_launcher,
)

_LIMIT_MB = 100
_RUN_LIMIT_SECONDS = 45
_POLL_SECONDS = 0.2
_ENDED = ("completed", "failed", "cancelled")

_REGISTER = """
import sys
from pathlib import Path
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore

database = Path(sys.argv[1])
RunMonitorStore(db_path=database)
store = SQLiteStateStore(db_path=database)
store.open()
try:
    for workspace in sys.argv[2:]:
        project = ProjectRegistry(store).register(Path(workspace).name, workspace)
        pipeline = PipelineRegistry(store).register(workspace, ".artalized/pipelines/step.yaml")
        print(project.id, pipeline.id)
finally:
    store.close()
"""

_PIPELINE = """
pipeline:
  id: {name}
  user_invocable: true
  nodes:
    begin:
      uuid: 8f1a2b3c-0000-0000-0000-00000000000{digit}
      type: start
      run_lane: main
    step:
      uuid: 8f1a2b3c-0000-0000-0000-00000000001{digit}
      type: script
      script: |
        {script}
      input:
        upstream_output: "${{nodes.begin.output}}"
"""

_WAIT_FOR_THE_OTHER_RUN = "touch started; while [ ! -e finish ]; do sleep 0.1; done; echo survived"
_CHILD = "import time; b = bytearray(40 << 20); time.sleep(20)"
_EXCEED = f"for i in 1 2 3 4 5; do /usr/bin/python3 -c '{_CHILD}' & done; wait"
_FILL_THE_SERVICE = f"for i in $(seq 40); do /usr/bin/python3 -c '{_CHILD}' & done; wait"
_SERVICE_LIMIT = "900M"


class _Server:
    """A server under the shipped unit text, with one project per pipeline."""

    def __init__(self, root: Path) -> None:
        self.home = root / "home"
        self.home.mkdir()
        self.database = root / "state.db"
        self.port = free_port()
        self.unit = f"artalized-server-req-bug-041-{uuid.uuid4().hex[:8]}.service"
        self.manager = SystemdUserServiceManager(
            unit_dir=Path(os.environ["XDG_RUNTIME_DIR"]) / "systemd" / "user", unit_name=self.unit
        )
        self._root = root
        self._ids: dict[str, tuple[str, str]] = {}

    def install(self, scripts: dict[str, str], settings: str) -> None:
        workspaces = [self._workspace(*entry) for entry in enumerate(scripts.items())]
        registered = subprocess.run(
            [server_python(), "-c", _REGISTER, str(self.database), *map(str, workspaces)],
            env={**os.environ, "HOME": str(self.home)},
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert registered.returncode == 0, registered.stderr
        for name, line in zip(scripts, registered.stdout.splitlines(), strict=True):
            project_id, pipeline_id = line.split()
            self._ids[name] = (project_id, pipeline_id)
        launcher = self._root / "launch-server.sh"
        write_launcher(
            launcher,
            home=self.home,
            port=self.port,
            server_arguments=f'--no-auth --db "{self.database}"',
        )
        variables = self._root / "service.env"
        variables.write_text(settings)
        self.manager.install(str(launcher), environment=ServiceEnvironment(env_file=variables))
        wait_until_serving(self.port)

    def _workspace(self, digit: int, item: tuple[str, str]) -> Path:
        name, script = item
        workspace = self._root / name
        (workspace / ".artalized" / "pipelines").mkdir(parents=True)
        subprocess.run(["git", "init", "-q", str(workspace)], check=True)
        text = _PIPELINE.format(name=name, digit=digit, script=script)
        (workspace / ".artalized" / "pipelines" / "step.yaml").write_text(text)
        return workspace

    def call(self, message: dict) -> dict:
        async def exchange() -> dict:
            async with websockets.connect(f"ws://127.0.0.1:{self.port}") as connection:
                await connection.send(json.dumps(message))
                return json.loads(await connection.recv())

        return asyncio.run(exchange())

    def start_run(self, name: str) -> str:
        reply = self.call({"type": "trigger_pipeline", "pipeline_id": self._ids[name][1]})
        assert reply["type"] == "pipeline_triggered", reply
        return reply["run_id"]

    def wait_for_end(self, name: str, run_id: str) -> dict:
        request = {"type": "runs.get", "run_id": run_id, "project_id": self._ids[name][0]}
        _wait(f"the run of {name} ends", lambda: self.call(request)["run"]["status"] in _ENDED)
        return self.call(request)

    def server_group(self) -> str:
        return Path(f"/proc/{main_pid(self.unit)}/cgroup").read_text().strip()

    def remove(self) -> None:
        if self.manager.status().installed:
            self.manager.uninstall()
        subprocess.run(["systemctl", "--user", "reset-failed", self.unit], capture_output=True)


def _wait(description: str, check: Callable[[], bool]) -> None:
    deadline = time.monotonic() + _RUN_LIMIT_SECONDS
    while not check():
        assert time.monotonic() < deadline, f"timed out waiting until {description}"
        time.sleep(_POLL_SECONDS)


@pytest.fixture
def server(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Server]:
    if "XDG_RUNTIME_DIR" not in os.environ:
        monkeypatch.setenv("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    # `install` enables lingering for $USER; a throwaway unit must not change that account setting.
    monkeypatch.delenv("USER", raising=False)
    monkeypatch.delenv("LOGNAME", raising=False)
    if not systemd_user_manager_available():
        message = "no reachable systemd user manager"
        if os.environ.get("ARTALIZED_SANDBOX_TESTS") == "required":
            pytest.fail(message)
        pytest.skip(message)
    throwaway = _Server(tmp_path)
    try:
        yield throwaway
    finally:
        throwaway.remove()


def test_a_step_ended_for_its_memory_leaves_the_server_and_another_run_alone(
    server: _Server, tmp_path: Path
) -> None:
    server.install(
        {"steady": _WAIT_FOR_THE_OTHER_RUN, "greedy": _EXCEED},
        settings=f"ARTALIZED_SANDBOX_MEMORY_MB={_LIMIT_MB}\n",
    )
    original_pid = main_pid(server.unit)

    steady_run = server.start_run("steady")
    _wait("the steady step runs", (tmp_path / "steady" / "started").exists)
    greedy = server.wait_for_end("greedy", server.start_run("greedy"))
    (tmp_path / "steady" / "finish").touch()
    steady = server.wait_for_end("steady", steady_run)

    assert greedy["run"]["status"] == "failed"
    assert "memory limit" in json.dumps(greedy)
    assert f"{_LIMIT_MB} MB" in json.dumps(greedy)
    assert steady["run"]["status"] == "completed"
    assert "survived" in json.dumps(steady)
    assert main_pid(server.unit) == original_pid

    # The groups the server made below its unit must not keep systemd from starting it again.
    server.manager.restart()
    wait_until_serving(server.port)
    assert main_pid(server.unit) != original_pid
    assert server.server_group().endswith(f"{server.unit}/artalized-server")


def test_a_step_without_a_limit_is_ended_before_the_server_when_memory_runs_out(
    server: _Server, tmp_path: Path
) -> None:
    """A limit on the whole service stands in for a machine without memory left."""
    server.install(
        {"steady": _WAIT_FOR_THE_OTHER_RUN, "greedy": _FILL_THE_SERVICE}, settings="# no limits\n"
    )
    limits = [f"MemoryMax={_SERVICE_LIMIT}", "MemorySwapMax=0"]
    command = ["systemctl", "--user", "set-property", "--runtime", server.unit, *limits]
    subprocess.run(command, check=True, capture_output=True, timeout=20)
    original_pid = main_pid(server.unit)

    greedy = server.wait_for_end("greedy", server.start_run("greedy"))
    steady_run = server.start_run("steady")
    _wait("the steady step runs", (tmp_path / "steady" / "started").exists)
    (tmp_path / "steady" / "finish").touch()
    steady = server.wait_for_end("steady", steady_run)

    assert greedy["run"]["status"] == "failed"
    assert "memory ran out on the host" in json.dumps(greedy)
    assert steady["run"]["status"] == "completed"
    assert main_pid(server.unit) == original_pid
