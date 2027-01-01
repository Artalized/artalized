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

"""How the upgrade supervisor is started, and the plan it is given (REQ-PLATFORM-081).

Windows and macOS are covered with stand-ins for their service managers only.
"""

import io
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ElementTree
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import server as server_command
from artalized_cli.config import Config
from artalized_cli.service import upgrade_launch, upgrade_supervisor
from artalized_cli.service.base import ServiceManager
from artalized_cli.service.launchd import LaunchdServiceManager
from artalized_cli.service.systemd import SystemdUserServiceManager
from artalized_cli.service.upgrade_launch import UpgradeLaunchError, start_upgrade
from artalized_cli.service.windows_task import TASK_NAME, WindowsTaskServiceManager
from artalized_pipeline.update_install import detect_installation
from artalized_pipeline.upgrade_state import (
    UpgradeOutcome,
    create_upgrade_marker,
    read_last_upgrade,
    upgrade_plan_path,
)

pytestmark = pytest.mark.skipif(os.name == "nt", reason="the stand-in installer needs POSIX")

_OLD, _NEW = "0.1.0", "0.2.0"
_SECRET = "hunter2secret"
_UNIT = "throwaway-1.service"
_TASK_NAMESPACE = "{http://schemas.microsoft.com/windows/2004/02/mit/task}"

#: Notes where it runs and what it was given, then fails like an installer without network.
_UV = """#!/bin/sh
{ cat /proc/self/cgroup; ps -o sid= -p $$; } > "$HOME/ran-in"
env > "$HOME/ran-with"
exit 3
"""


class _Runner:
    """Stands in for `subprocess.run` and keeps the commands."""

    def __init__(self, returncode: int = 0, stderr: str = "") -> None:
        self.calls: list[list[str]] = []
        self._answer = (returncode, stderr)

    def __call__(self, argv: list[str], **_options: object) -> subprocess.CompletedProcess:
        self.calls.append(argv)
        returncode, stderr = self._answer
        return subprocess.CompletedProcess(argv, returncode, stdout="", stderr=stderr)


class _QuietSystemd(SystemdUserServiceManager):
    """Its commands do nothing, for the tests that really run the supervisor."""

    def restart_commands(self, *, force: bool = False) -> list[list[str]]:
        return [["true"]]


class _Host:
    """A uv tool installation of 0.1.0 with a private index, and a marked upgrade."""

    def __init__(self, root: Path) -> None:
        self.home = root / "ho$me"
        self.record = self.home / ".artalized" / "registered-service.json"
        self.directory = self.record.parent / "upgrade"
        self.prefix = root / "tools" / "artalized"
        dist_info = self.prefix / "lib/python3.12/site-packages/artalized-0.1.0.dist-info"
        dist_info.mkdir(parents=True)
        (dist_info / "METADATA").write_text(
            "Metadata-Version: 2.1\nName: artalized\nVersion: 0.1.0\n"
        )
        (self.prefix / "uv-receipt.toml").write_text(
            '[tool]\nrequirements = [{ name = "artalized" }]\n\n[tool.options]\n'
            f'index-url = "https://ci:{_SECRET}@index.example/simple"\n'
        )
        self.uv = root / "bin" / "uv"
        self.uv.parent.mkdir()
        self.uv.write_text(_UV)
        self.uv.chmod(0o755)
        self.environ = {
            "PATH": f"{self.uv.parent}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(self.home),
            "PIPX_BIN_DIR": "/opt/pipx-bin",
            "https_proxy": "http://proxy.example:3128",
            "UV_INDEX_CORP_PASSWORD": _SECRET,
            "GITHUB_TOKEN": "not for the installer",
        }
        self.attempt_id = uuid.uuid4().hex
        create_upgrade_marker(self.directory, self.attempt_id, _NEW, _OLD)
        self.plan_path = upgrade_plan_path(self.directory, self.attempt_id)
        self.script = self.directory / "upgrade_supervisor.py"

    def systemd(self, kind=SystemdUserServiceManager) -> SystemdUserServiceManager:
        return kind(unit_dir=self.home / "units", unit_name=_UNIT)

    def launchd(self) -> LaunchdServiceManager:
        return LaunchdServiceManager(agents_dir=self.home / "agents", log_dir=self.home / "logs")

    def windows(self) -> WindowsTaskServiceManager:
        return WindowsTaskServiceManager(service_dir=self.home / "service")

    def start(self, manager: ServiceManager, platform: str, runner=None, **options) -> None:
        options = {"attempt_id": self.attempt_id, "target_version": _NEW} | options
        if runner is not None:
            options["runner"] = runner
        start_upgrade(
            manager,
            registered_record=self.record,
            prefix=self.prefix,
            environ=self.environ,
            platform=platform,
            **options,
        )

    def plan(self) -> dict:
        assert self.plan_path.is_file(), "no plan was written"
        return json.loads(self.plan_path.read_text())


@pytest.fixture
def host(tmp_path: Path) -> _Host:
    return _Host(tmp_path)


# --- the plan -------------------------------------------------------------------------------


def test_the_plan_holds_both_commands_and_the_way_out(host: _Host) -> None:
    host.start(host.systemd(), "linux", _Runner())
    plan = host.plan()
    versions = (plan["attempt_id"], plan["target_version"], plan["previous_version"])
    assert versions == (host.attempt_id, _NEW, _OLD)
    assert plan["upgrade"]["arguments"][:4] == [str(host.uv), "tool", "install", "--upgrade"]
    assert f"artalized=={_OLD}" in plan["rollback"]["arguments"]
    assert plan["prefix"] == str(host.prefix)
    assert plan["runtime_record"] == str(host.record)
    assert plan["restart"] == host.systemd().restart_commands()
    assert plan["rollback_restart"] == host.systemd().restart_commands(force=True)
    assert plan["manual_steps"][-1] == "artalized server restart"
    assert _SECRET not in " ".join(plan["manual_steps"])
    assert "limits" not in plan
    assert host.plan_path.stat().st_mode & 0o077 == 0
    assert host.script.read_bytes() == Path(upgrade_supervisor.__file__).read_bytes()


def test_the_plan_carries_what_the_installer_needs_and_no_other_variable(host: _Host) -> None:
    host.start(host.systemd(), "linux", _Runner())
    expected = {name: value for name, value in host.environ.items() if name != "GITHUB_TOKEN"}
    assert host.plan()["environment"] == expected
    assert host.plan()["upgrade"]["environment"]["UV_TOOL_DIR"] == str(host.prefix.parent)


def test_a_pinned_service_is_watched_through_the_record_of_its_workspace(host: _Host) -> None:
    manager = host.systemd()
    workspace = host.home / "project"
    (host.home / "units").mkdir()
    (host.home / "units" / _UNIT).write_text(
        f'ExecStart=/bin/artalized-server --config-dir "{workspace}"\n'
    )
    host.start(manager, "linux", _Runner(), limits={"wait": 3})
    assert host.plan()["runtime_record"] == str(workspace / ".artalized" / "dev.json")
    assert host.plan()["limits"] == {"wait": 3}


def test_each_service_manager_gives_its_own_commands(host: _Host) -> None:
    systemd, launchd, windows = host.systemd(), host.launchd(), host.windows()
    assert systemd.stop_commands_before_install() == []
    reload, clear_failure, restart = systemd.restart_commands()
    assert reload == ["systemctl", "--user", "daemon-reload"]
    assert "reset-failed" in " ".join(clear_failure)
    assert clear_failure[-1] == _UNIT
    assert restart == ["systemctl", "--user", "restart", _UNIT]
    assert systemd.restart_commands(force=True) == [
        reload,
        clear_failure,
        ["systemctl", "--user", "kill", "--signal=SIGKILL", _UNIT],
        restart,
    ]
    assert launchd.stop_commands_before_install() == []
    assert launchd.restart_commands() == launchd.restart_commands(force=True)
    # test_service_launchd.py runs them.
    assert launchd.restart_commands()[0] == [
        *("rm", "-f", str(host.home / "logs" / "server.failures"))
    ]
    # Windows cannot replace the files of a running program.
    assert windows.stop_commands_before_install() == [["schtasks", "/end", "/tn", TASK_NAME]]
    assert windows.restart_commands() == [["schtasks", "/run", "/tn", TASK_NAME]]


# --- the start ------------------------------------------------------------------------------


def test_linux_starts_a_transient_unit_of_its_own(host: _Host) -> None:
    runner = _Runner()
    host.start(host.systemd(), "linux", runner)
    assert len(runner.calls) == 1
    command = runner.calls[0]
    assert command[:2] == ["systemd-run", "--user"]
    assert f"--unit=artalized-upgrade-{host.attempt_id}.service" in command
    assert f"--working-directory={host.directory}" in command
    # systemd expands `$` in the arguments of a command, and `$$` stands for one.
    script, plan = (str(path).replace("$", "$$") for path in (host.script, host.plan_path))
    assert command[-4:] == [sys._base_executable, "-I", script, plan]  # type: ignore[attr-defined]
    assert _SECRET not in " ".join(command)


def test_windows_runs_a_task_of_its_own_that_nothing_else_starts(host: _Host) -> None:
    runner = _Runner()
    host.start(host.windows(), "windows", runner)
    assert len(runner.calls) == 2
    create, run = runner.calls
    name = create[create.index("/tn") + 1]
    assert name != TASK_NAME
    assert run == ["schtasks", "/run", "/tn", name]
    assert _SECRET not in " ".join(create)
    definition = Path(create[create.index("/xml") + 1])
    assert definition.read_bytes().decode("utf-16").startswith('<?xml version="1.0"')
    task = ElementTree.fromstring(definition.read_bytes())
    assert task.findall(f"{_TASK_NAMESPACE}Triggers/*") == []
    action = task.find(f".//{_TASK_NAMESPACE}Exec")
    assert action is not None
    assert action.findtext(f"{_TASK_NAMESPACE}WorkingDirectory") == str(host.directory)
    arguments = action.findtext(f"{_TASK_NAMESPACE}Arguments")
    assert arguments == f"-I {host.script} {host.plan_path}"


def _has_systemd() -> bool:
    if shutil.which("systemd-run") is None:
        return False
    shown = subprocess.run(["systemctl", "--user", "show-environment"], capture_output=True)
    return shown.returncode == 0


@pytest.mark.parametrize("platform", ["linux", "darwin"])
def test_the_supervisor_runs_apart_from_the_process_that_starts_it(
    host: _Host, platform: str
) -> None:
    if platform == "linux" and not _has_systemd():
        pytest.skip("no systemd user manager")
    host.start(host.systemd(_QuietSystemd), platform)
    end = time.monotonic() + 30
    while (result := read_last_upgrade(host.directory)) is None:
        assert time.monotonic() < end, "the supervisor left no result"
        time.sleep(0.05)
    assert result.attempt_id == host.attempt_id
    assert result.outcome is UpgradeOutcome.ROLLBACK_FAILED
    assert result.error == "the install command ended with exit code 3"
    *_, session = ran_in = (host.home / "ran-in").read_text().split()
    if platform == "linux":
        assert any(f"artalized-upgrade-{host.attempt_id}.service" in line for line in ran_in)
    assert int(session) != os.getsid(0)
    ran_with = (host.home / "ran-with").read_text().splitlines()
    assert f"UV_TOOL_DIR={host.prefix.parent}" in ran_with
    assert "https_proxy=http://proxy.example:3128" in ran_with


# --- refusals -------------------------------------------------------------------------------


@pytest.mark.parametrize("wrong", [{"attempt_id": "other"}, {"target_version": "9.9.9"}])
def test_only_the_marked_attempt_is_started(host: _Host, wrong: dict) -> None:
    runner = _Runner()
    with pytest.raises(UpgradeLaunchError, match="not marked"):
        host.start(host.systemd(), "linux", runner, **wrong)
    assert runner.calls == []
    assert not list(host.directory.glob("plan-*"))


def test_a_missing_installer_starts_nothing(host: _Host) -> None:
    host.uv.unlink()
    host.environ["PATH"] = str(host.uv.parent)
    runner = _Runner()
    with pytest.raises(UpgradeLaunchError, match="uv is not on the PATH"):
        host.start(host.systemd(), "linux", runner)
    assert runner.calls == []


def test_a_refused_start_leaves_no_plan_with_credentials(host: _Host) -> None:
    with pytest.raises(UpgradeLaunchError, match="systemd-run.*no bus"):
        host.start(host.systemd(), "linux", _Runner(returncode=1, stderr="no bus\n"))
    assert not host.plan_path.exists()


def test_the_hidden_action_starts_the_marked_attempt(
    host: _Host, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    started = []
    installation = detect_installation(host.prefix)
    monkeypatch.setattr(
        upgrade_launch, "detect_installation", lambda _prefix: installation, raising=False
    )
    monkeypatch.setattr(
        upgrade_launch, "_start_supervisor", lambda *given: started.append(given), raising=False
    )

    def act(target: str) -> tuple[int, str]:
        stderr = io.StringIO()
        arguments = ["server", "start-upgrade", "--attempt-id", host.attempt_id]
        code = server_command.run(
            build_arg_parser().parse_args([*arguments, "--target-version", target]),
            Config(server_url="ws://127.0.0.1:65535"),
            stdout=io.StringIO(),
            stderr=stderr,
            service_manager_factory=host.systemd,
            registered_service_record_path=host.record,
            environ=host.environ,
        )
        return code, stderr.getvalue()

    code, message = act("9.9.9")
    assert (code, started) == (EXIT_RUNTIME, [])
    assert message.startswith("error[upgrade_not_started]: ")
    assert act(_NEW) == (EXIT_OK, "")
    assert len(started) == 1
    with pytest.raises(SystemExit):
        build_arg_parser().parse_args(["server", "--help"])
    assert "start-upgrade" not in capsys.readouterr().out
