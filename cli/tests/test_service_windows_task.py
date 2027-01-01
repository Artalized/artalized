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

"""Unit coverage for the Windows Task Scheduler backend (REQ-PLATFORM-044).

No Windows host is available in this environment, so this backend is exercised only against a
fake `subprocess.run` -- never a real `schtasks.exe`. Real-machine verification is recorded as a
`Manual Tests Pending` item.
"""

import subprocess
from pathlib import Path

import pytest

from artalized_cli.service.base import ServiceManagerError
from artalized_cli.service.windows_task import TASK_NAME, WindowsTaskServiceManager
from artalized_pipeline.update_advice import manual_upgrade_steps
from artalized_pipeline.update_install import Installation, InstallMethod


class _FakeRunner:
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
def runner() -> _FakeRunner:
    return _FakeRunner()


@pytest.fixture
def service_dir(tmp_path: Path) -> Path:
    return tmp_path / "service"


class TestInstall:
    def test_writes_wrapper_and_task_xml(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        message = manager.install(r"C:\artalized\artalized-server.exe")

        wrapper = service_dir / "artalized-server.cmd"
        xml = service_dir / "artalized-server-task.xml"
        assert wrapper.exists()
        assert xml.exists()
        assert r"C:\artalized\artalized-server.exe" in wrapper.read_text()
        xml_text = xml.read_text()
        assert "<LogonTrigger>" in xml_text
        assert "<RestartOnFailure>" in xml_text
        assert str(wrapper) in xml_text
        assert TASK_NAME in message

    def test_creates_via_schtasks(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        manager.install(r"C:\artalized\artalized-server.exe")

        create_calls = [c for c in runner.calls if c[:2] == ["schtasks", "/create"]]
        assert len(create_calls) == 1
        assert TASK_NAME in create_calls[0]

    def test_schtasks_failure_raises(self, runner: _FakeRunner, service_dir: Path) -> None:
        runner.set_result(("schtasks", "/create"), returncode=1, stderr="boom")
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        with pytest.raises(ServiceManagerError, match="boom"):
            manager.install(r"C:\artalized\artalized-server.exe")


class TestRestartBound:
    """REQ-BUG-017 AC-003: Task Scheduler stops restarting after a bounded failure count."""

    def test_restart_count_is_bounded(self, runner: _FakeRunner, service_dir: Path) -> None:
        WindowsTaskServiceManager(runner=runner, service_dir=service_dir).install(
            r"C:\artalized\artalized-server.exe"
        )

        xml_text = (service_dir / "artalized-server-task.xml").read_text()
        assert "<Count>5</Count>" in xml_text
        assert "<Count>999</Count>" not in xml_text


class TestFailureReporting:
    """REQ-BUG-017 AC-004: status names the failure state and the last server error."""

    def test_failed_task_reports_exit_code_and_last_log_line(
        self, runner: _FakeRunner, service_dir: Path
    ) -> None:
        runner.set_result(
            ("schtasks", "/query"),
            stdout="Status:               Ready\nLast Result:          1\n",
        )
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)
        manager.install(r"C:\artalized\artalized-server.exe")
        (service_dir / "server.log").write_text(
            "Traceback (most recent call last):\n"
            "ModuleNotFoundError: No module named 'artalized_pipeline'\n"
        )

        status = manager.status()

        assert status.failed is True
        assert "exit code 1" in status.detail
        assert (
            "Last error: ModuleNotFoundError: No module named 'artalized_pipeline'" in status.detail
        )

    @pytest.mark.parametrize("last_result", [267011, 267014], ids=["never ran", "ended by user"])
    def test_task_that_did_not_fail_is_not_reported_failed(
        self, runner: _FakeRunner, service_dir: Path, last_result: int
    ) -> None:
        runner.set_result(
            ("schtasks", "/query"),
            stdout=f"Status:               Ready\nLast Result:          {last_result}\n",
        )
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)
        manager.install(r"C:\artalized\artalized-server.exe")

        assert manager.status().failed is False

    def test_reinstalling_an_unchanged_failed_task_starts_it_again(
        self, runner: _FakeRunner, service_dir: Path
    ) -> None:
        runner.set_result(
            ("schtasks", "/query"),
            stdout="Status:               Ready\nLast Result:          1\n",
        )
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)
        manager.install(r"C:\artalized\artalized-server.exe")
        runner.calls.clear()

        manager.install(r"C:\artalized\artalized-server.exe")

        assert ["schtasks", "/run", "/tn", TASK_NAME] in runner.calls


class TestUninstall:
    def test_removes_task_and_wrapper(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)
        manager.install(r"C:\artalized\artalized-server.exe")

        manager.uninstall()

        assert not (service_dir / "artalized-server-task.xml").exists()
        assert not (service_dir / "artalized-server.cmd").exists()
        delete_calls = [c for c in runner.calls if c[:2] == ["schtasks", "/delete"]]
        assert len(delete_calls) == 1

    def test_raises_when_nothing_installed(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        with pytest.raises(ServiceManagerError, match="No Task Scheduler task"):
            manager.uninstall()


class TestStatus:
    def test_not_installed(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        status = manager.status()

        assert status.installed is False
        assert status.detail == "Not installed."

    def test_running(self, runner: _FakeRunner, service_dir: Path) -> None:
        runner.set_result(("schtasks", "/query"), stdout="Status:               Running\n")
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)
        manager.install(r"C:\artalized\artalized-server.exe")

        status = manager.status()

        assert status.running is True


class TestLogs:
    def test_tails_the_log_file(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)
        manager.install(r"C:\artalized\artalized-server.exe")
        log_path = service_dir / "server.log"
        log_path.write_text("\n".join(f"line{i}" for i in range(10)) + "\n")

        output = manager.logs(3)

        assert output == "line7\nline8\nline9"

    def test_missing_log_file_returns_empty(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        assert manager.logs(10) == ""


class TestRestart:
    def test_ends_the_task_then_runs_it_again(self, runner: _FakeRunner, service_dir: Path) -> None:
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        manager.restart()

        assert runner.calls == [
            ["schtasks", "/end", "/tn", TASK_NAME],
            ["schtasks", "/run", "/tn", TASK_NAME],
        ]

    def test_failed_run_raises(self, runner: _FakeRunner, service_dir: Path) -> None:
        runner.set_result(("schtasks", "/run"), returncode=1, stderr="access denied")
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        with pytest.raises(ServiceManagerError, match="restart.*access denied"):
            manager.restart()


class TestRunsProcess:
    def test_a_server_started_by_the_tasks_wrapper_is_the_registered_process(
        self, runner: _FakeRunner, service_dir: Path
    ) -> None:
        wrapper = str(service_dir / "artalized-server.cmd")
        responses = iter(["650\n", f'cmd.exe /c "{wrapper}"\n'])

        def scripted(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
            return subprocess.CompletedProcess(argv, 0, stdout=next(responses), stderr="")

        manager = WindowsTaskServiceManager(runner=scripted, service_dir=service_dir)

        assert manager.runs_process(800) is True

    def test_a_server_started_by_anything_else_is_not(
        self, runner: _FakeRunner, service_dir: Path
    ) -> None:
        responses = iter(["650\n", "powershell.exe\n"])

        def scripted(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
            return subprocess.CompletedProcess(argv, 0, stdout=next(responses), stderr="")

        manager = WindowsTaskServiceManager(runner=scripted, service_dir=service_dir)

        assert manager.runs_process(800) is False

    def test_an_unreadable_parent_is_not(self, runner: _FakeRunner, service_dir: Path) -> None:
        runner.set_result(("powershell",), returncode=1)
        manager = WindowsTaskServiceManager(runner=runner, service_dir=service_dir)

        assert manager.runs_process(800) is False


def test_the_manual_upgrade_steps_stop_the_service_as_this_backend_does(tmp_path: Path) -> None:
    installation = Installation(InstallMethod.UNKNOWN, tmp_path)
    steps = manual_upgrade_steps(installation, "0.1.0", registered_service=True, windows=True)
    stop_commands = WindowsTaskServiceManager().stop_commands_before_install()
    assert [steps[0]] == [subprocess.list2cmdline(command) for command in stop_commands]
