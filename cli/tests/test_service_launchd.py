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

"""Unit coverage for the macOS launchd backend (REQ-PLATFORM-044).

No macOS host is available in this environment, so this backend is exercised only against a
fake `subprocess.run` -- never a real `launchctl`. Real-machine verification is recorded as a
`Manual Tests Pending` item.
"""

import os
import plistlib
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from artalized_cli.service.base import ServiceManagerError
from artalized_cli.service.launchd import LABEL, LaunchdServiceManager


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
def dirs(tmp_path: Path) -> tuple[Path, Path]:
    return tmp_path / "LaunchAgents", tmp_path / "Logs"


class TestInstall:
    def test_writes_plist_with_restart_and_run_at_load(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        message = manager.install("/opt/venv/bin/artalized-server")

        plist_path = agents_dir / f"{LABEL}.plist"
        assert plist_path.exists()
        with plist_path.open("rb") as handle:
            plist = plistlib.load(handle)
        assert plist["Label"] == LABEL
        wrapper_path = log_dir / "launch-server.sh"
        assert plist["ProgramArguments"] == ["/bin/sh", str(wrapper_path)]
        assert "/opt/venv/bin/artalized-server --restart-on-upgrade\n" in wrapper_path.read_text()
        assert plist["RunAtLoad"] is True
        assert plist["KeepAlive"] == {"SuccessfulExit": False}
        assert str(plist_path) in message

    def test_bootstraps_via_launchctl(self, runner: _FakeRunner, dirs: tuple[Path, Path]) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        manager.install("/opt/venv/bin/artalized-server")

        bootstrap_calls = [c for c in runner.calls if c[:2] == ["launchctl", "bootstrap"]]
        assert len(bootstrap_calls) == 1

    def test_launchctl_failure_raises(self, runner: _FakeRunner, dirs: tuple[Path, Path]) -> None:
        agents_dir, log_dir = dirs
        runner.set_result(("launchctl", "bootstrap"), returncode=1, stderr="boom")
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        with pytest.raises(ServiceManagerError, match="boom"):
            manager.install("/opt/venv/bin/artalized-server")

    def test_reinstall_boots_out_existing_registration_first(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        """A second install() over an already-bootstrapped label must not raise.

        Regression test for bug-001: launchctl's `bootstrap` errors with "service already
        loaded" when the Label is already registered, unlike systemd's `enable --now` (naturally
        idempotent) and Windows' `schtasks /create /f` (force-overwrite). install() must boot
        out any pre-existing registration before re-bootstrapping.
        """
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install("/opt/venv/bin/artalized-server")
        runner.calls.clear()

        manager.install("/opt/venv/bin/artalized-server", agents_dir.parent)

        bootout_calls = [c for c in runner.calls if c[:2] == ["launchctl", "bootout"]]
        bootstrap_calls = [c for c in runner.calls if c[:2] == ["launchctl", "bootstrap"]]
        assert len(bootout_calls) == 1
        assert len(bootstrap_calls) == 1
        assert runner.calls.index(bootout_calls[0]) < runner.calls.index(bootstrap_calls[0])

    def test_reinstall_succeeds_even_when_bootout_fails(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        """The pre-install bootout is best-effort: a failure (label not actually loaded despite
        a stale plist file on disk) must not block the fresh bootstrap.
        """
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install("/opt/venv/bin/artalized-server")
        runner.set_result(("launchctl", "bootout"), returncode=1, stderr="No such process")

        manager.install("/opt/venv/bin/artalized-server", agents_dir.parent)

        bootstrap_calls = [c for c in runner.calls if c[:2] == ["launchctl", "bootstrap"]]
        assert len(bootstrap_calls) == 2


class TestUninstall:
    def test_removes_plist_and_boots_out(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install("/opt/venv/bin/artalized-server")

        manager.uninstall()

        assert not (agents_dir / f"{LABEL}.plist").exists()
        bootout_calls = [c for c in runner.calls if c[:2] == ["launchctl", "bootout"]]
        assert len(bootout_calls) == 1

    def test_raises_when_nothing_installed(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        with pytest.raises(ServiceManagerError, match="No launchd agent"):
            manager.uninstall()


@pytest.mark.skipif(sys.platform == "win32", reason="the launchd wrapper is a POSIX shell script")
class TestRestartBound:
    """REQ-BUG-017 AC-003: the agent stops relaunching after a bounded number of failed starts."""

    @staticmethod
    def _fake_server(directory: Path, exit_code: int) -> Path:
        script = directory / "fake-server"
        invocations = directory / "invocations"
        script.write_text(f'#!/bin/sh\necho start >> "{invocations}"\nexit {exit_code}\n')
        script.chmod(script.stat().st_mode | stat.S_IEXEC)
        return script

    @staticmethod
    def _launch(wrapper_path: Path) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["/bin/sh", str(wrapper_path)], capture_output=True, text=True, check=False
        )

    def test_wrapper_gives_up_with_a_successful_exit_after_the_bound(
        self, runner: _FakeRunner, dirs: tuple[Path, Path], tmp_path: Path
    ) -> None:
        agents_dir, log_dir = dirs
        server = self._fake_server(tmp_path, exit_code=1)
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install(str(server))
        wrapper_path = log_dir / "launch-server.sh"

        exit_codes = [self._launch(wrapper_path).returncode for _ in range(5)]
        final_launch = self._launch(wrapper_path)

        assert exit_codes == [1] * 5
        assert final_launch.returncode == 0
        assert "5 consecutive failed starts" in final_launch.stderr
        assert (tmp_path / "invocations").read_text().count("start") == 5

    def test_clean_run_resets_the_failure_counter(
        self, runner: _FakeRunner, dirs: tuple[Path, Path], tmp_path: Path
    ) -> None:
        agents_dir, log_dir = dirs
        server = self._fake_server(tmp_path, exit_code=0)
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install(str(server))
        state_path = log_dir / "server.failures"
        state_path.write_text("4 1\n")

        result = self._launch(log_dir / "launch-server.sh")

        assert result.returncode == 0
        assert not state_path.exists()

    def test_wrapper_is_executable_and_agent_runs_it(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir).install(
            "/opt/venv/bin/artalized-server"
        )

        assert os.access(log_dir / "launch-server.sh", os.X_OK)


class TestFailureReporting:
    """REQ-BUG-017 AC-004: status names the failure state and the last server error."""

    def test_failed_agent_reports_exit_status_and_last_log_error(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install("/opt/venv/bin/artalized-server")
        (log_dir / "server.failures").write_text("5 1\n")
        (log_dir / "server.log").write_text(
            "Traceback (most recent call last):\n"
            "ModuleNotFoundError: No module named 'artalized_pipeline'\n"
            "artalized-launcher: not starting the server: 5 consecutive failed starts\n"
        )

        status = manager.status()

        assert status.failed is True
        assert "exit status 1" in status.detail
        assert (
            "Last error: ModuleNotFoundError: No module named 'artalized_pipeline'" in status.detail
        )

    def test_reinstalling_an_unchanged_failed_agent_clears_the_counter(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install("/opt/venv/bin/artalized-server")
        (log_dir / "server.failures").write_text("5 1\n")

        manager.install("/opt/venv/bin/artalized-server")

        assert runner.calls[-2:] == manager.restart_commands()


class TestStatus:
    def test_not_installed(self, runner: _FakeRunner, dirs: tuple[Path, Path]) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        status = manager.status()

        assert status.installed is False
        assert status.detail == "Not installed."

    def test_running(self, runner: _FakeRunner, dirs: tuple[Path, Path]) -> None:
        agents_dir, log_dir = dirs
        runner.set_result(("launchctl", "print"), stdout="state = running\n")
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install("/opt/venv/bin/artalized-server")

        status = manager.status()

        assert status.running is True


class TestLogs:
    def test_tails_the_log_file(self, runner: _FakeRunner, dirs: tuple[Path, Path]) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)
        manager.install("/opt/venv/bin/artalized-server")
        log_path = log_dir / "server.log"
        log_path.write_text("\n".join(f"line{i}" for i in range(10)) + "\n")

        output = manager.logs(3)

        assert output == "line7\nline8\nline9"

    def test_missing_log_file_returns_empty(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        assert manager.logs(10) == ""


_FAKE_LAUNCHCTL = """#!/bin/sh
echo "$*" >> "$LAUNCHCTL_LOG"
case "$1" in
    print | kickstart) [ -n "$AGENT_LOADED" ] || { echo "not loaded" >&2; exit 113; } ;;
esac
"""


@pytest.mark.skipif(os.name == "nt", reason="the stand-in for launchctl needs POSIX")
class TestRestart:
    @pytest.fixture
    def launchctl_log(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
        """Puts a stand-in for `launchctl` on the PATH; returns the file with its calls."""
        program = tmp_path / "bin" / "launchctl"
        program.parent.mkdir()
        program.write_text(_FAKE_LAUNCHCTL)
        program.chmod(0o755)
        log = tmp_path / "launchctl.log"
        monkeypatch.setenv("PATH", f"{program.parent}{os.pathsep}{os.environ['PATH']}")
        monkeypatch.setenv("LAUNCHCTL_LOG", str(log))
        monkeypatch.setenv("AGENT_LOADED", "")
        return log

    @pytest.mark.parametrize("loaded", ["yes", ""])
    def test_the_commands_start_the_agent_whether_or_not_it_is_loaded(
        self,
        dirs: tuple[Path, Path],
        launchctl_log: Path,
        monkeypatch: pytest.MonkeyPatch,
        loaded: str,
    ) -> None:
        monkeypatch.setenv("AGENT_LOADED", loaded)
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(agents_dir=agents_dir, log_dir=log_dir)
        log_dir.mkdir(parents=True)
        (log_dir / "server.failures").write_text("3 1")

        for command in manager.restart_commands():
            result = subprocess.run(command, capture_output=True, text=True)
            assert result.returncode == 0, result.stderr

        domain = f"gui/{os.getuid()}"
        started = (
            f"kickstart -k {domain}/{LABEL}"
            if loaded
            else f"bootstrap {domain} {agents_dir / LABEL}.plist"
        )
        assert launchctl_log.read_text().splitlines()[-1] == started
        assert not (log_dir / "server.failures").exists()

    @pytest.mark.parametrize("action", ["restart", "reset_failure"])
    def test_a_restart_runs_the_commands_an_upgrade_runs(
        self, runner: _FakeRunner, dirs: tuple[Path, Path], action: str
    ) -> None:
        agents_dir, log_dir = dirs
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        getattr(manager, action)()

        assert runner.calls == manager.restart_commands()

    def test_a_failed_restart_raises_with_the_error_of_launchctl(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        runner.set_result(("/bin/sh",), returncode=1, stderr="not loaded")
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        with pytest.raises(ServiceManagerError, match="restart.*not loaded"):
            manager.restart()


class TestRunsProcess:
    def test_the_agent_pid_and_its_child_are_the_registered_process(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        runner.set_result(("launchctl", "print"), stdout="state = running\n\tpid = 700\n")
        runner.set_result(("ps", "-o", "ppid=", "-p", "701"), stdout=" 700\n")
        runner.set_result(("ps", "-o", "ppid=", "-p", "999"), stdout=" 1\n")
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        assert manager.runs_process(700) is True
        assert manager.runs_process(701) is True
        assert manager.runs_process(999) is False

    def test_an_agent_without_a_pid_runs_no_process(
        self, runner: _FakeRunner, dirs: tuple[Path, Path]
    ) -> None:
        agents_dir, log_dir = dirs
        runner.set_result(("launchctl", "print"), stdout="state = waiting\n")
        manager = LaunchdServiceManager(runner=runner, agents_dir=agents_dir, log_dir=log_dir)

        assert manager.runs_process(700) is False
