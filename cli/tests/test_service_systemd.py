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

"""Unit coverage for the systemd user-unit backend (REQ-PLATFORM-044 TC-001/TC-002/TC-003)."""

import subprocess
from pathlib import Path

import pytest

from artalized_cli.service.base import ServiceManagerError
from artalized_cli.service.systemd import UNIT_NAME, SystemdUserServiceManager


class _FakeRunner:
    """Records every invocation and returns a canned `CompletedProcess` per argv prefix."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self._results: dict[tuple[str, ...], subprocess.CompletedProcess] = {}

    def set_result(
        self,
        argv_prefix: tuple[str, ...],
        *,
        returncode: int = 0,
        stdout: str = "",
        stderr: str = "",
    ) -> None:
        self._results[argv_prefix] = subprocess.CompletedProcess(
            argv_prefix, returncode, stdout=stdout, stderr=stderr
        )

    def __call__(self, argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        self.calls.append(argv)
        for prefix, result in self._results.items():
            if tuple(argv[: len(prefix)]) == prefix:
                return result
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")


@pytest.fixture
def unit_dir(tmp_path: Path) -> Path:
    return tmp_path / "systemd-user"


@pytest.fixture
def runner() -> _FakeRunner:
    return _FakeRunner()


class TestInstall:
    def test_writes_unit_file_with_no_manual_editing_required(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        message = manager.install("/opt/venv/bin/artalized-server")

        unit_path = unit_dir / UNIT_NAME
        assert unit_path.exists()
        content = unit_path.read_text()
        assert "ExecStart=/opt/venv/bin/artalized-server" in content
        assert "Restart=on-failure" in content
        assert "\nDelegate=yes\n" in content
        assert "\nOOMPolicy=continue\n" in content
        assert "WantedBy=default.target" in content
        assert str(unit_path) in message

    def test_enables_and_starts_via_systemctl(self, runner: _FakeRunner, unit_dir: Path) -> None:
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        manager.install("/opt/venv/bin/artalized-server")

        assert ["systemctl", "--user", "daemon-reload"] in runner.calls
        assert ["systemctl", "--user", "enable", "--now", UNIT_NAME] in runner.calls

    def test_linger_failure_is_reported_not_raised(
        self, runner: _FakeRunner, unit_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("USER", "somebody")
        runner.set_result(("loginctl", "enable-linger"), returncode=1, stderr="not permitted")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        message = manager.install("/opt/venv/bin/artalized-server")

        assert "Linger could not be enabled" in message

    def test_systemctl_failure_raises_service_manager_error(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        runner.set_result(("systemctl", "--user", "enable"), returncode=1, stderr="boom")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        with pytest.raises(ServiceManagerError, match="boom"):
            manager.install("/opt/venv/bin/artalized-server")


_MODULE_NOT_FOUND = "ModuleNotFoundError: No module named 'artalized_pipeline'"
_CRASH_JOURNAL = (
    "Traceback (most recent call last):\n"
    f"{_MODULE_NOT_FOUND}\n"
    "artalized-server.service: Main process exited, code=exited, status=1/FAILURE\n"
    "artalized-server.service: Failed with result 'exit-code'.\n"
    "Failed to start Artalized server.\n"
)


class TestRestartBound:
    """REQ-BUG-017 AC-003: the unit stops restarting after a bounded number of failed starts."""

    @staticmethod
    def _unit_setting(unit_text: str, name: str) -> int:
        line = next(line for line in unit_text.splitlines() if line.startswith(f"{name}="))
        return int(line.partition("=")[2])

    def test_unit_declares_a_start_limit_its_restart_delay_reaches(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        SystemdUserServiceManager(runner=runner, unit_dir=unit_dir).install("/opt/artalized-server")

        unit_text = (unit_dir / UNIT_NAME).read_text()
        burst = self._unit_setting(unit_text, "StartLimitBurst")
        interval = self._unit_setting(unit_text, "StartLimitIntervalSec")
        restart_delay = self._unit_setting(unit_text, "RestartSec")
        assert burst == 5
        assert interval > burst * restart_delay
        assert unit_text.index("StartLimitBurst") < unit_text.index("[Service]")


class TestFailureReporting:
    """REQ-BUG-017 AC-004: status names the failure state and the last server error."""

    @staticmethod
    def _failed_runner(runner: _FakeRunner) -> _FakeRunner:
        runner.set_result(("systemctl", "--user", "is-active"), returncode=3, stdout="failed\n")
        runner.set_result(("systemctl", "--user", "is-enabled"), stdout="enabled\n")
        runner.set_result(
            ("systemctl", "--user", "show"),
            stdout=(
                "ActiveState=failed\nSubState=failed\nResult=start-limit-hit\nExecMainStatus=1\n"
            ),
        )
        runner.set_result(("journalctl",), stdout=_CRASH_JOURNAL)
        return runner

    def test_status_reports_failure_state_and_last_error(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        manager = SystemdUserServiceManager(runner=self._failed_runner(runner), unit_dir=unit_dir)
        manager.install("/opt/venv/bin/artalized-server")

        status = manager.status()

        assert status.failed is True
        assert status.running is False
        assert "start-limit-hit" in status.detail
        assert "exit status 1" in status.detail
        assert f"Last error: {_MODULE_NOT_FOUND}" in status.detail

    def test_stopped_without_failure_is_not_reported_failed(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        runner.set_result(("systemctl", "--user", "is-active"), returncode=3, stdout="inactive\n")
        runner.set_result(
            ("systemctl", "--user", "show"), stdout="ActiveState=inactive\nResult=success\n"
        )
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)
        manager.install("/opt/venv/bin/artalized-server")

        status = manager.status()

        assert status.failed is False
        assert "Last error" not in status.detail

    def test_reinstalling_an_unchanged_failed_unit_clears_the_failure(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        manager = SystemdUserServiceManager(runner=self._failed_runner(runner), unit_dir=unit_dir)
        manager.install("/opt/venv/bin/artalized-server")
        runner.calls.clear()

        message = manager.install("/opt/venv/bin/artalized-server")

        assert ["systemctl", "--user", "reset-failed", UNIT_NAME] in runner.calls
        assert ["systemctl", "--user", "start", UNIT_NAME] in runner.calls
        assert "nothing changed" in message

    def test_reinstalling_over_a_failed_unit_clears_the_failure_before_starting(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)
        manager.install("/opt/venv/bin/artalized-server")
        runner.calls.clear()

        manager.install("/opt/other/artalized-server")

        reset_index = runner.calls.index(["systemctl", "--user", "reset-failed", UNIT_NAME])
        enable_index = runner.calls.index(["systemctl", "--user", "enable", "--now", UNIT_NAME])
        assert reset_index < enable_index


class TestUninstall:
    def test_removes_unit_file_and_disables(self, runner: _FakeRunner, unit_dir: Path) -> None:
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)
        manager.install("/opt/venv/bin/artalized-server")

        manager.uninstall()

        assert not (unit_dir / UNIT_NAME).exists()
        assert ["systemctl", "--user", "disable", "--now", UNIT_NAME] in runner.calls

    def test_raises_when_nothing_installed(self, runner: _FakeRunner, unit_dir: Path) -> None:
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        with pytest.raises(ServiceManagerError, match="No systemd user unit"):
            manager.uninstall()


class TestStatus:
    def test_not_installed(self, runner: _FakeRunner, unit_dir: Path) -> None:
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        status = manager.status()

        assert status.installed is False
        assert status.running is False
        assert status.detail == "Not installed."

    def test_installed_and_running(self, runner: _FakeRunner, unit_dir: Path) -> None:
        runner.set_result(("systemctl", "--user", "is-active"), stdout="active\n")
        runner.set_result(("systemctl", "--user", "is-enabled"), stdout="enabled\n")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)
        manager.install("/opt/venv/bin/artalized-server")

        status = manager.status()

        assert status.installed is True
        assert status.running is True
        assert "running" in status.detail
        assert "enabled" in status.detail

    def test_installed_but_stopped(self, runner: _FakeRunner, unit_dir: Path) -> None:
        runner.set_result(("systemctl", "--user", "is-active"), returncode=3, stdout="inactive\n")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)
        manager.install("/opt/venv/bin/artalized-server")

        status = manager.status()

        assert status.running is False
        assert "stopped" in status.detail


class TestLogs:
    def test_returns_journalctl_output(self, runner: _FakeRunner, unit_dir: Path) -> None:
        runner.set_result(("journalctl",), stdout="line1\nline2\n")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        output = manager.logs(20)

        assert output == "line1\nline2\n"
        journal_calls = [c for c in runner.calls if c[0] == "journalctl"]
        assert journal_calls == [
            ["journalctl", "--user", "-u", UNIT_NAME, "-n", "20", "--no-pager"]
        ]

    def test_journalctl_failure_raises(self, runner: _FakeRunner, unit_dir: Path) -> None:
        runner.set_result(("journalctl",), returncode=1, stderr="no journal")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        with pytest.raises(ServiceManagerError, match="no journal"):
            manager.logs(20)


class TestRestart:
    def test_reloads_the_unit_before_restarting_it(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        manager.restart()

        assert runner.calls == manager.restart_commands()
        assert runner.calls[0] == ["systemctl", "--user", "daemon-reload"]
        assert runner.calls[-1] == ["systemctl", "--user", "restart", UNIT_NAME]

    def test_failed_restart_raises_with_the_systemctl_error(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        runner.set_result(("systemctl", "--user", "restart"), returncode=1, stderr="no such unit")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        with pytest.raises(ServiceManagerError, match="restart.*no such unit"):
            manager.restart()

    def test_an_injected_unit_name_is_used_for_every_command(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        manager = SystemdUserServiceManager(
            runner=runner, unit_dir=unit_dir, unit_name="throwaway-1.service"
        )

        manager.restart()

        assert ["systemctl", "--user", "restart", "throwaway-1.service"] in runner.calls
        assert not any(UNIT_NAME in word for call in runner.calls for word in call)


class TestRunsProcess:
    def test_the_units_main_pid_is_the_registered_process(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        runner.set_result(("systemctl", "--user", "show"), stdout="4242\n")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        assert manager.runs_process(4242) is True
        assert manager.runs_process(4243) is False

    def test_a_failed_query_is_not_the_registered_process(
        self, runner: _FakeRunner, unit_dir: Path
    ) -> None:
        runner.set_result(("systemctl", "--user", "show"), returncode=1, stdout="4242\n")
        manager = SystemdUserServiceManager(runner=runner, unit_dir=unit_dir)

        assert manager.runs_process(4242) is False
