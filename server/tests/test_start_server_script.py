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

"""Behavioural tests for ``scripts/start-server.sh``.

The script is exercised against a stub interpreter rather than the real server: it
is copied into a throwaway repository root whose ``.venv/bin/python`` is a shell
script printing to both streams and exiting with a chosen status. That keeps the
tee redirection, the log-path derivation, the exit-status forwarding, and the
signal delivery testable without binding a port or starting a real server.
"""

import contextlib
import os
import shutil
import signal
import subprocess
import time
import uuid
from pathlib import Path

import pytest

_SCRIPT_SOURCE = Path(__file__).resolve().parents[2] / "scripts" / "start-server.sh"
_SLEEP_BINARY = Path(shutil.which("sleep") or "/bin/sleep")

_STUB_TEMPLATE = """#!/usr/bin/env bash
echo "stdout line"
echo "stderr line" >&2
exit {exit_code}
"""


def _make_repo(root: Path, exit_code: int) -> Path:
    """Build a fake repository root whose venv python is a stub, and return the script."""
    venv_bin = root / ".venv" / "bin"
    venv_bin.mkdir(parents=True)
    # start-server.sh re-runs dev-setup unless this marker binary is present.
    (venv_bin / "artalized-engine").write_text("#!/usr/bin/env bash\nexit 0\n")
    (venv_bin / "artalized-engine").chmod(0o755)
    stub = venv_bin / "python"
    stub.write_text(_STUB_TEMPLATE.format(exit_code=exit_code))
    stub.chmod(0o755)

    scripts_dir = root / "scripts"
    scripts_dir.mkdir()
    script = scripts_dir / "start-server.sh"
    shutil.copy(_SCRIPT_SOURCE, script)
    script.chmod(0o755)
    return script


def _run(script: Path) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env.pop("ARTALIZED_SERVER_LOG", None)
    return subprocess.run(
        ["bash", str(script)],
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
        check=False,
    )


class TestStartServerLogging:
    def test_output_reaches_terminal_and_log(self, tmp_path: Path) -> None:
        script = _make_repo(tmp_path, exit_code=0)
        result = _run(script)
        log_text = (tmp_path / ".artalized" / "server.log").read_text()
        assert "stdout line" in result.stdout
        assert "stderr line" in result.stderr
        assert "stdout line" in log_text
        assert "stderr line" in log_text

    def test_streams_stay_separate_for_the_caller(self, tmp_path: Path) -> None:
        """Both streams reach the log, but stderr must not collapse into stdout."""
        script = _make_repo(tmp_path, exit_code=0)
        result = _run(script)
        assert "stderr line" not in result.stdout
        assert "stdout line" not in result.stderr

    def test_log_path_is_printed_at_startup(self, tmp_path: Path) -> None:
        script = _make_repo(tmp_path, exit_code=0)
        result = _run(script)
        assert f"Server log: {tmp_path / '.artalized' / 'server.log'}" in result.stdout

    def test_log_path_is_exported_to_the_server(self, tmp_path: Path) -> None:
        script = _make_repo(tmp_path, exit_code=0)
        stub = tmp_path / ".venv" / "bin" / "python"
        stub.write_text('#!/usr/bin/env bash\necho "LOG=${ARTALIZED_SERVER_LOG}"\n')
        stub.chmod(0o755)
        result = _run(script)
        assert f"LOG={tmp_path / '.artalized' / 'server.log'}" in result.stdout

    def test_log_is_anchored_at_the_repository_root(self, tmp_path: Path) -> None:
        """Two roots stand in for two worktrees: neither log may reach the other."""
        first = tmp_path / "wt-a"
        second = tmp_path / "wt-b"
        first.mkdir()
        second.mkdir()
        script_a = _make_repo(first, exit_code=0)
        script_b = _make_repo(second, exit_code=0)
        (first / ".venv" / "bin" / "python").write_text('#!/usr/bin/env bash\necho "from-a"\n')
        (first / ".venv" / "bin" / "python").chmod(0o755)
        (second / ".venv" / "bin" / "python").write_text('#!/usr/bin/env bash\necho "from-b"\n')
        (second / ".venv" / "bin" / "python").chmod(0o755)

        _run(script_a)
        _run(script_b)

        log_a = (first / ".artalized" / "server.log").read_text()
        log_b = (second / ".artalized" / "server.log").read_text()
        assert "from-a" in log_a and "from-b" not in log_a
        assert "from-b" in log_b and "from-a" not in log_b

    def test_log_is_truncated_on_each_start(self, tmp_path: Path) -> None:
        script = _make_repo(tmp_path, exit_code=0)
        log = tmp_path / ".artalized" / "server.log"
        log.parent.mkdir(exist_ok=True)
        log.write_text("output from a previous run\n")
        _run(script)
        assert "output from a previous run" not in log.read_text()

    @pytest.mark.parametrize("exit_code", [0, 1, 42])
    def test_server_exit_status_is_forwarded_through_the_pipe(
        self, tmp_path: Path, exit_code: int
    ) -> None:
        """The logging path must report the server's status, not the tee's."""
        script = _make_repo(tmp_path, exit_code=exit_code)
        assert _run(script).returncode == exit_code


class TestStartServerSignalDelivery:
    """The launcher must not outlive the server as an unsignalled parent."""

    def _start_sleeper(self, tmp_path: Path) -> tuple[subprocess.Popen[bytes], Path, str]:
        """Start the launcher over a stub that ``exec``s a long-lived sleeper.

        The stub ``exec``s ``sleep`` rather than forking it, so the recorded PID
        is the long-lived process itself -- the analogue of the server owning the
        launcher's PID -- and no child is left behind for the launcher to orphan.
        ``exec -a`` gives that process a marker argv[0] unique to this run, so any
        survivor is detectable with ``pgrep -f``.
        """
        script = _make_repo(tmp_path, exit_code=0)
        pid_file = tmp_path / "server.pid"
        marker = f"artalized-stub-server-{uuid.uuid4().hex}"
        stub = tmp_path / ".venv" / "bin" / "python"
        stub.write_text(
            f'#!/usr/bin/env bash\necho "$$" > "{pid_file}"\n'
            f'exec -a "{marker}" "{_SLEEP_BINARY}" 30\n'
        )
        stub.chmod(0o755)

        env = dict(os.environ)
        env.pop("ARTALIZED_SERVER_LOG", None)
        process = subprocess.Popen(
            ["bash", str(script)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        )
        deadline = time.monotonic() + 15
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        return process, pid_file, marker

    @staticmethod
    def _surviving_sleepers(marker: str) -> list[str]:
        """Return the PIDs of any still-running process carrying ``marker``."""
        result = subprocess.run(
            ["pgrep", "-f", marker],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        return [line for line in result.stdout.split() if line]

    def _assert_no_survivor(self, marker: str) -> None:
        """Fail if the stub server outlived the launcher, after cleaning it up."""
        deadline = time.monotonic() + 10
        survivors = self._surviving_sleepers(marker)
        while survivors and time.monotonic() < deadline:
            time.sleep(0.05)
            survivors = self._surviving_sleepers(marker)
        for pid in survivors:
            with contextlib.suppress(ProcessLookupError, ValueError):
                os.kill(int(pid), signal.SIGKILL)
        assert not survivors, f"stub server survived the launcher: {survivors}"

    def test_server_owns_the_launcher_pid(self, tmp_path: Path) -> None:
        """`exec` semantics: a signal to the script's PID reaches the server itself."""
        process, pid_file, marker = self._start_sleeper(tmp_path)
        try:
            assert pid_file.exists(), "stub server never started"
            assert int(pid_file.read_text().strip()) == process.pid
        finally:
            process.terminate()
            process.wait(timeout=10)
        self._assert_no_survivor(marker)

    def test_sigterm_to_the_launcher_stops_the_server(self, tmp_path: Path) -> None:
        """No orphan may survive holding the dev port after the launcher is signalled."""
        process, pid_file, marker = self._start_sleeper(tmp_path)
        try:
            server_pid = int(pid_file.read_text().strip())
            assert server_pid == process.pid, "stub server is not the signalled process"
            process.send_signal(signal.SIGTERM)
            # A negative status is the signal that killed it: proof the SIGTERM
            # reached the long-lived process instead of a bash launcher exiting.
            assert process.wait(timeout=15) == -signal.SIGTERM
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
        self._assert_no_survivor(marker)


class TestServerLogIsIgnored:
    def test_log_path_is_gitignored(self) -> None:
        """The log lives inside the repository, so .gitignore must cover it."""
        repo_root = Path(__file__).resolve().parents[2]
        result = subprocess.run(
            ["git", "check-ignore", "-q", str(repo_root / ".artalized" / "server.log")],
            cwd=repo_root,
            timeout=30,
            check=False,
        )
        assert result.returncode == 0
