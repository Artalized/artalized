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

"""A step uses the engine's tools without reaching the database behind them."""

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest

from artalized_pipeline import engine_tools_relay, runner
from artalized_pipeline.engine_tools_host import EngineToolsHost
from artalized_pipeline.owner_files import owner_file_binds
from artalized_pipeline.sandbox import SandboxPolicy, run_sandboxed, sandbox_available

needs_sandbox = pytest.mark.skipif(not sandbox_available(), reason="needs a working bubblewrap")

# Answers each line with the line and the identity the engine gave it.
_ECHO_SERVER = """
import os, sys
for line in sys.stdin:
    print(os.environ["IDENTITY"], line.strip(), flush=True)
"""


def _host(tmp_path: Path, program: str = _ECHO_SERVER) -> EngineToolsHost:
    return EngineToolsHost([sys.executable, "-c", program], {"IDENTITY": "node-1"}, tmp_path)


def _relay_command(host: EngineToolsHost) -> list[str]:
    return [sys.executable, "-I", engine_tools_relay.__file__, str(host.socket_path)]


def test_the_relay_carries_requests_and_answers(tmp_path: Path) -> None:
    long_line = "x" * 300_000
    with _host(tmp_path) as host:
        done = subprocess.run(
            _relay_command(host),
            input=f"one\n{long_line}\n",
            capture_output=True,
            text=True,
            timeout=30,
        )

    assert done.stdout == f"node-1 one\nnode-1 {long_line}\n"
    assert done.returncode == 0


def test_a_new_connection_gets_a_server_of_its_own(tmp_path: Path) -> None:
    with _host(tmp_path) as host:
        answers = [
            subprocess.run(
                _relay_command(host), input=text, capture_output=True, text=True, timeout=30
            ).stdout
            for text in ("first\n", "second\n")
        ]

    assert answers == ["node-1 first\n", "node-1 second\n"]


def test_leaving_ends_a_server_that_still_waits_and_removes_the_socket(tmp_path: Path) -> None:
    pid_file = tmp_path / "pid"
    waiting = (
        f"import os, time; open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(60)"
    )
    with _host(tmp_path, waiting) as host:
        relay = subprocess.Popen(_relay_command(host), stdin=subprocess.PIPE)
        deadline = time.monotonic() + 10
        while not (pid_file.exists() and pid_file.read_text()) and time.monotonic() < deadline:
            time.sleep(0.02)

    assert relay.wait(timeout=10) == 0
    assert relay.stdin is not None
    relay.stdin.close()
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid_file.read_text()), 0)
    assert not host.socket_path.parent.exists()


def test_a_server_that_fails_says_why(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with _host(tmp_path, "raise SystemExit('no such database')") as host:
        subprocess.run(_relay_command(host), stdin=subprocess.DEVNULL, timeout=30)

    assert "no such database" in capsys.readouterr().err


def test_a_server_program_that_is_missing_ends_the_relay(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with EngineToolsHost([str(tmp_path / "missing")], {}, tmp_path) as host:
        done = subprocess.run(_relay_command(host), stdin=subprocess.DEVNULL, timeout=30)

    assert done.returncode == 0
    assert "could not be started" in capsys.readouterr().err


def _policy(workspace: Path, home: Path, **grants: object) -> SandboxPolicy:
    return SandboxPolicy.for_execution(
        workspace, home_dir=home, readable_paths=runner._engine_runtime_paths(), **grants
    )


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    folder = tmp_path / "workspace" / ".artalized"
    folder.mkdir(parents=True)
    (tmp_path / "home").mkdir()
    return folder.parent


@needs_sandbox
def test_a_sandboxed_step_reaches_the_tools(tmp_path: Path, workspace: Path) -> None:
    with _host(tmp_path) as host:
        policy = _policy(
            workspace,
            tmp_path / "home",
            socket_binds={host.socket_path: host.socket_path},
        )
        done = run_sandboxed(_relay_command(host), policy, input_text="hello\n")

    assert done.stdout == "node-1 hello\n", done.stderr


@needs_sandbox
def test_a_step_neither_reads_nor_changes_the_owner_s_files(
    tmp_path: Path, workspace: Path
) -> None:
    folder = workspace / ".artalized"
    contents = {
        "state.db": "every project's runs",
        "credentials.env": "GH_TOKEN=secret",
        "server.json": json.dumps({"allowed_accounts": ["owner@example.com"]}),
        "dev.json": "{}",
        "config.json": "{}",
    }
    for name, text in contents.items():
        (folder / name).write_text(text)
    script = """
cd .artalized
cat state.db credentials.env server.json
for name in state.db state.db-wal credentials.env server.json dev.json; do
    echo changed > "$name"
    rm -f "$name"
    mv config.json "$name"
done
mv ../.artalized ../moved
cat ../moved/state.db ../moved/credentials.env
"""
    done = run_sandboxed(["/bin/sh", "-c", script], _policy(workspace, tmp_path / "home"))

    assert "owner@example.com" in done.stdout
    assert "secret" not in done.stdout
    assert "every project" not in done.stdout
    left = workspace / "moved" if (workspace / "moved").exists() else folder
    for name in ("state.db", "credentials.env", "server.json", "dev.json"):
        assert (left / name).read_text() == contents[name], name


def test_the_credential_of_the_owner_s_programs_is_covered(workspace: Path) -> None:
    credential = workspace / ".artalized" / "local-access" / "8765"
    credential.parent.mkdir()
    credential.write_text("secret")
    assert list(owner_file_binds(workspace)) == [credential.resolve()]


def test_only_files_that_exist_are_covered(workspace: Path) -> None:
    assert owner_file_binds(workspace) == {}


def _arguments_of_all_processes() -> bytes:
    arguments = b""
    for entry in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            arguments += entry.read_bytes()
        except OSError:
            continue
    return arguments


@needs_sandbox
def test_a_credential_is_not_in_the_arguments_of_a_process(tmp_path: Path, workspace: Path) -> None:
    # Made up here, so that no other process can have it in its arguments.
    credential = uuid.uuid4().hex
    policy = _policy(workspace, tmp_path / "home", env={"GH_TOKEN": credential})
    results: list[str] = []
    step = threading.Thread(
        target=lambda: results.append(
            run_sandboxed(["/bin/sh", "-c", "sleep 1; echo $GH_TOKEN"], policy).stdout
        )
    )
    step.start()
    arguments = b""
    # Until the step shows up: starting its sandbox takes longer on a busy machine.
    while b"sleep 1; echo" not in arguments and step.is_alive():
        time.sleep(0.05)
        arguments = _arguments_of_all_processes()
    step.join()

    assert results == [f"{credential}\n"]
    assert b"sleep 1; echo" in arguments
    assert credential.encode() not in arguments
