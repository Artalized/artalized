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

"""The upgrade supervisor, run as it runs on a host: a copied file, the base interpreter, `-I`.

A stand-in program is the installer, the service manager and the server (REQ-PLATFORM-081).
"""

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from artalized_cli.service import upgrade_supervisor
from artalized_pipeline.upgrade_state import (
    IN_PROGRESS_FILE,
    LastUpgrade,
    UpgradeOutcome,
    create_upgrade_marker,
    read_last_upgrade,
    upgrade_plan_path,
    withdraw_upgrade_marker,
    write_private_json,
)

pytestmark = pytest.mark.skipif(os.name == "nt", reason="the stand-in service needs POSIX")

_OLD, _NEW = "0.1.0", "0.2.0"
_MANUAL_STEPS = ["uv tool install --upgrade artalized", "artalized server restart"]

_STAND_IN = """
import http.server, json, os, pathlib, shutil, signal, subprocess, sys, time

root = pathlib.Path(__file__).parent
record_path = root / "registered-service.json"
site = root / "tool/lib/python3.12/site-packages"
action, *rest = sys.argv[1:]

def record():
    return json.loads(record_path.read_text())

def installed():
    return next(site.glob("artalized-*.dist-info")).name.split("-")[1].removesuffix(".dist")

def log():
    marker = json.loads((root / "upgrade/in-progress.json").read_text())
    entry = [action, *rest, marker["phase"], marker["claimed"], marker["deadline"] - time.time()]
    with (root / "log").open("a") as file:
        file.write(json.dumps(entry) + "\\n")

def stop():
    try:
        os.kill(record()["server_pid"], signal.SIGKILL)
    except (FileNotFoundError, ProcessLookupError):
        pass

def serve():
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200 if self.path == "/health" else 404)
            self.end_headers()
        def log_message(self, *args):
            pass
    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    record_path.write_text(json.dumps({
        "port": server.server_port, "server_version": rest[0], "server_pid": os.getpid(),
        "server_started_at": str(time.time()),
    }))
    server.serve_forever()

if action == "serve":
    serve()
log()
if action == "install":
    shutil.rmtree(site, ignore_errors=True)
    info = site / f"artalized-{rest[0]}.dist-info"
    info.mkdir(parents=True)
    (info / "METADATA").write_text(f"Metadata-Version: 2.1\\nName: artalized\\nVersion: {rest[0]}\\n")
elif action == "stop":
    stop()
elif action == "restart":
    stop()
    if installed() not in os.environ.get("SILENT", "").split():
        subprocess.Popen([sys.executable, __file__, "serve", installed()], start_new_session=True,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
elif action == "hang":
    child = subprocess.Popen(["sleep", "60"])
    (root / "child").write_text(str(child.pid))
    time.sleep(60)
elif action == "fail":
    print(os.environ.get("SAYS", "it broke"))
    sys.exit(3)
"""


class _Host:
    """A server of version 0.1.0 that runs, and a plan that upgrades it."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.directory = root / "upgrade"
        self.directory.mkdir()
        self.program = root / "stand_in.py"
        self.program.write_text(_STAND_IN)
        self.script = self.directory / "upgrade_supervisor.py"
        shutil.copyfile(upgrade_supervisor.__file__, self.script)
        self.plan = {
            "attempt_id": "a1",
            "target_version": _NEW,
            "previous_version": _OLD,
            "manual_steps": _MANUAL_STEPS,
            "prefix": str(root / "tool"),
            "runtime_record": str(root / "registered-service.json"),
            "environment": {},
            "upgrade": self.install(_NEW),
            "rollback": self.install(_OLD),
            "stop": [],
            "restart": [self.command("restart")],
            "rollback_restart": [self.command("restart", "by-force")],
            "limits": {"stop": 5, "install": 20, "restart": 20, "wait": 20},
        }
        create_upgrade_marker(self.directory, "a1", _NEW, _OLD)
        subprocess.run(self.command("install", _OLD), check=True)
        subprocess.run(self.command("restart"), check=True)
        _until(lambda: self.record().get("server_version") == _OLD)
        self.first_pid = self.record()["server_pid"]
        (root / "log").unlink()

    def command(self, *arguments: str) -> list[str]:
        return [sys.executable, str(self.program), *arguments]

    def install(self, version: str, **environment: str) -> dict:
        return {"arguments": self.command("install", version), "environment": environment}

    def failing_install(self, **environment: str) -> dict:
        return {"arguments": self.command("fail"), "environment": environment}

    def record(self) -> dict:
        try:
            return json.loads((self.root / "registered-service.json").read_text())
        except (OSError, ValueError):
            return {}

    def write_plan(self) -> Path:
        path = upgrade_plan_path(self.directory, "a1")
        write_private_json(path, self.plan)
        return path

    def start(self) -> subprocess.Popen:
        base_interpreter = getattr(sys, "_base_executable", sys.executable)
        # unread-pipe-ok: the supervisor prints a few lines, which communicate() reads
        return subprocess.Popen(
            [base_interpreter, "-I", str(self.script), str(self.write_plan())],
            cwd=self.directory,
            env={"PATH": os.environ["PATH"], "HOME": str(self.root)},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def supervise(self) -> LastUpgrade | None:
        """Run the supervisor to its end, which leaves neither a marker nor a plan."""
        process = self.start()
        self.output, _ = process.communicate(timeout=90)
        self.exit_code = process.returncode
        assert not (self.directory / IN_PROGRESS_FILE).exists()
        assert not list(self.directory.glob("plan-*"))
        assert not list(self.directory.glob(".*"))
        return read_last_upgrade(self.directory)

    def log(self) -> list[list]:
        path = self.root / "log"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def phases(self) -> list[tuple[str, str]]:
        """Each command that ran with the phase that the marker named meanwhile."""
        return [(" ".join(entry[:-3]), entry[-3]) for entry in self.log()]


def _until(condition, seconds: float = 20) -> None:
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, "the condition was not met in time"
        time.sleep(0.05)


def _is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@pytest.fixture
def host(tmp_path):
    host = _Host(tmp_path)
    yield host
    # By its unique path: a server that has only just started is in no record yet.
    subprocess.run(["pkill", "-KILL", "-f", str(host.program)], check=False)


# --- the way it should go -------------------------------------------------------------------


def test_an_upgrade_ends_with_the_new_version_answering(host):
    result = host.supervise()
    assert result is not None and result.outcome is UpgradeOutcome.SUCCEEDED
    assert (result.attempt_id, result.previous_version, result.target_version) == ("a1", _OLD, _NEW)
    assert (result.error, result.rollback_error) == (None, None)
    assert host.record()["server_version"] == _NEW
    assert host.record()["server_pid"] != host.first_pid
    assert host.phases() == [(f"install {_NEW}", "install"), ("restart", "restart")]
    assert host.exit_code == 0


def test_every_phase_renews_the_deadline_to_its_own_limit(host):
    host.supervise()
    limits = [host.plan["limits"][phase] for phase in ("install", "restart")]
    for entry, limit in zip(host.log(), limits, strict=True):
        claimed, seconds_left = entry[-2:]
        assert claimed is True
        assert limit < seconds_left <= limit + 30


def test_where_files_are_locked_the_server_stops_before_the_install(host):
    host.plan["stop"] = [host.command("stop")]
    result = host.supervise()
    assert result is not None and result.outcome is UpgradeOutcome.SUCCEEDED
    assert host.phases()[:2] == [("stop", "stop"), (f"install {_NEW}", "install")]


# --- failures -------------------------------------------------------------------------------


def _fail_install(host: _Host) -> str:
    host.plan["upgrade"] = host.failing_install()
    return "the install command ended with exit code 3: it broke"


def _install_other_version(host: _Host) -> str:
    host.plan["upgrade"] = host.install("0.3.0")
    return f"the install command left version 0.3.0 installed instead of {_NEW}"


def _exceed_install_limit(host: _Host) -> str:
    host.plan["upgrade"] = {"arguments": host.command("hang"), "environment": {}}
    host.plan["limits"]["install"] = 2
    return "the install command was stopped after 2 seconds"


def _miss_installer(host: _Host) -> str:
    host.plan["upgrade"] = {"arguments": [str(host.root / "no-uv")], "environment": {}}
    return "the install command could not be run: No such file or directory"


def _never_answer(host: _Host) -> str:
    host.plan["environment"] = {"SILENT": _NEW}
    host.plan["limits"]["wait"] = 3
    return f"version {_NEW} did not answer within 3 seconds"


def _fail_restart(host: _Host) -> str:
    # Fails for the new version only, as a unit does whose program cannot start.
    script = f'"$0" "$1" restart; test ! -e {host.root}/tool/lib/python3.12/site-packages/*{_NEW}*'
    host.plan["restart"] = [["sh", "-c", script, sys.executable, str(host.program)]]
    return "the restart command ended with exit code 1"


@pytest.mark.parametrize(
    "break_it",
    [
        _fail_install,
        _install_other_version,
        _exceed_install_limit,
        _miss_installer,
        _never_answer,
        _fail_restart,
    ],
)
def test_a_failed_upgrade_puts_the_previous_version_back(host, break_it):
    expected_error = break_it(host)
    result = host.supervise()
    assert result is not None and result.outcome is UpgradeOutcome.ROLLED_BACK
    assert result.error == expected_error
    assert result.rollback_error is None
    assert host.record()["server_version"] == _OLD
    assert host.record()["server_pid"] != host.first_pid
    assert host.phases()[-2:] == [
        (f"install {_OLD}", "rollback_install"),
        ("restart by-force", "rollback_restart"),
    ]
    assert host.exit_code == 1


def test_a_command_past_its_limit_leaves_no_process_behind(host):
    _exceed_install_limit(host)
    host.supervise()
    child = int((host.root / "child").read_text())
    _until(lambda: not _is_alive(child))


def test_a_failed_stop_installs_nothing_and_starts_the_service_again(host):
    host.plan["stop"] = [host.command("fail")]
    result = host.supervise()
    assert result is not None and result.outcome is UpgradeOutcome.NOT_STARTED
    assert result.error == "the stop command ended with exit code 3: it broke"
    assert [command for command, _phase in host.phases()] == ["fail", "restart"]


def test_a_server_that_survives_the_stop_counts_as_a_failed_stop(host):
    host.plan["stop"] = [["true"]]
    host.plan["limits"]["stop"] = 1
    result = host.supervise()
    assert result is not None and result.outcome is UpgradeOutcome.NOT_STARTED
    assert result.error == f"the server process {host.first_pid} still ran after 1 seconds"
    assert [command for command, _phase in host.phases()] == ["restart"]


def test_a_rollback_goes_on_when_the_crashed_server_cannot_be_stopped(host):
    _never_answer(host)
    # Fails once the server is gone, as ending a task does that no longer runs.
    script = (
        f'pid=$(sed "s/.*server_pid.: *//;s/,.*//" {host.plan["runtime_record"]}); kill -9 $pid'
    )
    host.plan["stop"] = [["sh", "-c", script]]
    result = host.supervise()
    assert result is not None and result.outcome is UpgradeOutcome.ROLLED_BACK
    assert host.record()["server_version"] == _OLD


@pytest.mark.parametrize("stops_first", [False, True])
def test_a_failed_rollback_records_both_errors_and_the_way_out(host, stops_first):
    host.plan["upgrade"] = host.failing_install(SAYS="no new version")
    host.plan["rollback"] = host.failing_install(SAYS="no old version")
    host.plan["stop"] = [host.command("stop")] if stops_first else []
    result = host.supervise()
    assert result is not None and result.outcome is UpgradeOutcome.ROLLBACK_FAILED
    assert result.error == "the install command ended with exit code 3: no new version"
    assert result.rollback_error == "the install command ended with exit code 3: no old version"
    assert list(result.manual_steps) == _MANUAL_STEPS
    if stops_first:
        assert host.phases()[-1] == ("restart", "restart")
    else:
        # The old server still runs from memory; a restart could take it down for good.
        assert _is_alive(host.first_pid)


def test_an_interrupted_upgrade_leaves_a_result_and_no_marker(host):
    host.plan["upgrade"] = {"arguments": host.command("hang"), "environment": {}}
    process = host.start()
    _until(lambda: (host.root / "child").exists())
    process.send_signal(signal.SIGTERM)
    process.communicate(timeout=20)
    result = read_last_upgrade(host.directory)
    assert result is not None and result.outcome is UpgradeOutcome.ROLLBACK_FAILED
    assert result.error == "the upgrade was interrupted"
    assert not (host.directory / IN_PROGRESS_FILE).exists()
    assert not list(host.directory.glob("plan-*"))


# --- taking over ----------------------------------------------------------------------------


def _withdraw(host: _Host) -> None:
    withdraw_upgrade_marker(host.directory, "a1")


def _expire(host: _Host) -> None:
    path = host.directory / IN_PROGRESS_FILE
    path.write_text(json.dumps(json.loads(path.read_text()) | {"deadline": time.time() - 1}))


def _start_other_attempt(host: _Host) -> None:
    _withdraw(host)
    create_upgrade_marker(host.directory, "a2", _NEW, _OLD)


@pytest.mark.parametrize("change_marker", [_withdraw, _expire, _start_other_attempt])
def test_a_late_supervisor_does_nothing(host, change_marker):
    change_marker(host)
    path = host.directory / IN_PROGRESS_FILE
    marker = path.read_text() if path.exists() else None
    host.start().communicate(timeout=30)
    assert host.log() == []
    assert read_last_upgrade(host.directory) is None
    assert (path.read_text() if path.exists() else None) == marker
    assert not list(host.directory.glob("plan-*"))


# --- secrets --------------------------------------------------------------------------------


def test_index_credentials_of_a_failed_command_are_not_recorded(host):
    url = "https://alice:p%40ss-w0rd@index.example/simple?token=t0ken-value"
    says = f"cannot read {url} as alice with p@ss-w0rd, t0ken-value or hunter22 " + "x" * 80_000
    says += f"\n\x1b[31merror\x1b[0m: {url} alice p@ss-w0rd p%40ss-w0rd t0ken-value hunter22"
    host.plan["environment"] = {"UV_INDEX_CORP_PASSWORD": "hunter22"}
    host.plan["upgrade"] = host.failing_install(UV_DEFAULT_INDEX=url, SAYS=says)
    result = host.supervise()
    assert result is not None and result.error is not None
    assert "error: https://index.example/simple" in result.error
    recorded = host.output + "".join(path.read_text() for path in host.directory.glob("*.json"))
    for secret in ("alice", "p@ss-w0rd", "p%40ss-w0rd", "t0ken-value", "hunter22"):
        assert secret not in recorded
