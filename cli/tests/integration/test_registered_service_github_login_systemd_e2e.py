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

"""REQ-SECURITY-015 AC-005: a registered service conveys the owner's GitHub login by grant alone.

A real server runs under a real, throwaway ``systemd --user`` unit that ``artalized server install``
generated without ``--credential``. A stub ``gh`` first on the recorded PATH answers a sentinel, so
no real login is read. Granting ``github_session`` to the pipeline's pack is the only change between
the two attempts: the server refuses the first run and names the missing permission, and in the
second one only the declaring step has the sentinel, while the unit file stays byte for byte the
same and the pinned workspace stays in effect.

The test never touches the operator's own ``artalized-server`` unit or ``~/.artalized``. It is
skipped when no systemd user manager is reachable.
"""

import contextlib
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import server as server_command
from artalized_cli.commands.server import EXIT_OK
from artalized_cli.config import Config
from artalized_cli.service.systemd import SystemdUserServiceManager

from .systemd_harness import (
    USER_UNIT_DIR,
    free_port,
    main_pid,
    process_environment,
    server_python,
    systemd_user_manager_available,
    wait_until_serving,
    write_launcher,
)

_COMMAND_TIMEOUT_SECONDS = 120
_SENTINEL = "sentinel-owner-login"
_PACK = "login-pack"
_STEP_NAMES = {
    "5b0e7c52-3a51-4c55-8f0e-0a4c5d6e7f12": "declaring",
    "5b0e7c52-3a51-4c55-8f0e-0a4c5d6e7f13": "silent",
}
# The steps print the outcome of a comparison, never the credential they received.
_REPORT_LOGIN = (
    f'if [ "${{GH_TOKEN-}}" = {_SENTINEL} ]; then echo login=sentinel; '
    'elif [ -n "${GH_TOKEN-}" ]; then echo login=other; else echo login=absent; fi'
)
_MANIFEST = {
    "name": _PACK,
    "description": "A pack whose one pipeline reports which steps received the login.",
    "version": "0.1.0",
    "supported_artalized_version": ">=0.1.0",
}
_PIPELINE = f"""\
pipeline:
  id: login-probe
  pack: {_PACK}
  description: Report which steps received the owner's login.
  keywords: [login probe]
  nodes:
    begin:
      uuid: 5b0e7c52-3a51-4c55-8f0e-0a4c5d6e7f11
      type: start
      run_lane: main
    declaring:
      uuid: 5b0e7c52-3a51-4c55-8f0e-0a4c5d6e7f12
      type: script
      script: {json.dumps(_REPORT_LOGIN)}
      capabilities:
        credentials: [GH_TOKEN]
    silent:
      uuid: 5b0e7c52-3a51-4c55-8f0e-0a4c5d6e7f13
      type: script
      script: {json.dumps(_REPORT_LOGIN)}
  edges:
    - from: begin
      to: declaring
    - from: declaring
      to: silent
"""

pytestmark = pytest.mark.skipif(
    not systemd_user_manager_available(), reason="no reachable systemd user manager"
)


class _PinnedService:
    """One throwaway service pinned to a workspace, and the CLI that talks to it."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        server_python()
        self.unit_name = f"artalized-server-req-security-015-{uuid.uuid4().hex[:8]}.service"
        self.manager = SystemdUserServiceManager(unit_name=self.unit_name)
        self.unit_path = USER_UNIT_DIR / self.unit_name
        self.port = free_port()
        self.home = tmp_path / "home"
        self.home.mkdir()
        self.database = tmp_path / "server-state.db"
        self.env_file = tmp_path / "state" / "service.env"
        self.cli_environment = {
            name: value
            for name, value in os.environ.items()
            if not name.startswith(("ARTALIZED_", "GIT_")) and name != "GH_TOKEN"
        }
        self.cli_environment["HOME"] = str(self.home)
        self.cli_environment["ARTALIZED_SERVER_URL"] = f"ws://127.0.0.1:{self.port}"
        self.workspace = self._commit_repository("app", {"README.md": "hello\n"})

        launcher = tmp_path / "launch-server.sh"
        write_launcher(
            launcher,
            home=self.home,
            port=self.port,
            server_arguments=f'--db "{self.database}" --no-auth "$@"',
        )
        stub_directory = tmp_path / "install-shell-bin"
        stub_directory.mkdir()
        stub_gh = stub_directory / "gh"
        stub_gh.write_text(f"#!/bin/sh\necho {_SENTINEL}\n")
        stub_gh.chmod(0o755)

        # `install` enables lingering for $USER; a throwaway unit must not change that setting.
        for name in ("USER", "LOGNAME", "ARTALIZED_SANDBOX", "GH_TOKEN"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("PATH", f"{stub_directory}{os.pathsep}{os.environ['PATH']}")
        # The launcher lives under the system temporary directory, which install refuses.
        monkeypatch.setattr(tempfile, "gettempdir", lambda: str(tmp_path / "unused-system-tmp"))
        real_which = shutil.which

        def which(name: str, *args: object, **kwargs: object) -> str | None:
            if name == "artalized-server":
                return str(launcher)
            return real_which(name, *args, **kwargs)

        monkeypatch.setattr(shutil, "which", which)

    def _commit_repository(self, name: str, files: dict[str, str]) -> Path:
        path = self.home / "work" / name
        for relative, text in files.items():
            (path / relative).parent.mkdir(parents=True, exist_ok=True)
            (path / relative).write_text(text, encoding="utf-8")
        for arguments in (
            ["init", "-q"],
            ["add", "."],
            ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "initial"],
        ):
            self._git(path, *arguments)
        return path.resolve()

    def _git(self, repository: Path, *arguments: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repository), *arguments],
            check=True,
            env=self.cli_environment,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def register_project_with_pack(self) -> None:
        """Register the workspace and a pack it declares from a git checkout.

        Only a pipeline registered from a pack belongs to it: a workspace pipeline naming the pack
        in its own ``pack:`` line is ungranted.
        """
        checkout = self._commit_repository(
            _PACK,
            {"manifest.json": json.dumps(_MANIFEST), "pipelines/login-probe.yaml": _PIPELINE},
        )
        self.cli("project", "add", ".")
        project_id, config_root = self._query(
            "SELECT id, config_root FROM projects WHERE workspace_path = ?", str(self.workspace)
        )[0]
        declaration = {
            "name": _PACK,
            "git": f"https://example.invalid/{_PACK}.git",
            "ref": self._git(checkout, "rev-parse", "HEAD"),
            "checkout": str(checkout),
        }
        Path(config_root).mkdir(parents=True, exist_ok=True)
        (Path(config_root) / "dependencies.json").write_text(json.dumps({"packs": [declaration]}))
        self.cli("pack", "register", "--project", project_id, "--pack", _PACK)

    def install(self) -> None:
        stdout, stderr = io.StringIO(), io.StringIO()
        exit_code = server_command.run(
            build_arg_parser().parse_args(
                ["server", "install", "--workspace", str(self.workspace)]
            ),
            Config(server_url=f"ws://127.0.0.1:{self.port}"),
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=lambda: self.manager,
            service_env_path=self.env_file,
        )
        assert (exit_code, stderr.getvalue()) == (EXIT_OK, "")
        wait_until_serving(self.port)

    def cli(self, *arguments: str) -> str:
        result = self._run_cli(*arguments)
        assert result.returncode == 0, f"{arguments}: {result.stdout}{result.stderr}"
        return result.stdout

    def refusal_of_a_run(self) -> str:
        """Try to run the pipeline and return why the server refuses it."""
        result = self._run_cli("run", "login-probe")
        assert result.returncode != 0, result.stdout
        return result.stderr

    def _run_cli(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys; from artalized_cli.app import main; sys.exit(main(sys.argv[1:]))",
                *arguments,
            ],
            cwd=self.workspace,
            env=self.cli_environment,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_COMMAND_TIMEOUT_SECONDS,
        )

    def _query(self, statement: str, *parameters: str) -> list[tuple]:
        with contextlib.closing(sqlite3.connect(self.database)) as connection:
            return connection.execute(statement, parameters).fetchall()

    def logins_seen_by_a_run(self) -> dict[str, str]:
        """Run the pipeline and return what each step reported about its credential."""
        run_id = re.search(r"\(run ([^)]+)\)", self.cli("run", "login-probe")).group(1)
        rows = self._query("SELECT node_id, output FROM node_runs WHERE run_id = ?", run_id)
        return {_STEP_NAMES[node]: output.strip() for node, output in rows if node in _STEP_NAMES}

    def published_workspace(self) -> str:
        record = self.home / ".artalized" / "registered-service.json"
        return json.loads(record.read_text())["pinned_workspace"]

    def remove(self) -> None:
        if self.unit_path.exists():
            self.manager.uninstall()
        subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True)
        subprocess.run(["systemctl", "--user", "reset-failed", self.unit_name], capture_output=True)


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_PinnedService]:
    pinned = _PinnedService(tmp_path, monkeypatch)
    try:
        yield pinned
    finally:
        pinned.remove()


def test_granting_the_pack_is_all_a_registered_service_needs_to_convey_the_login(
    service: _PinnedService,
) -> None:
    service.install()
    installed_definition = service.unit_path.read_text()
    service.register_project_with_pack()

    refusal = service.refusal_of_a_run()
    service.cli("pack", "grant", "--capability", "github_session", "--pack", _PACK)
    after_grant = service.logins_seen_by_a_run()

    assert "pack_permissions_missing" in refusal
    assert "github_session" in refusal
    assert after_grant == {"declaring": "login=sentinel", "silent": "login=absent"}
    assert service.unit_path.read_text() == installed_definition
    assert "GH_TOKEN" not in installed_definition
    assert _SENTINEL not in installed_definition
    assert not service.env_file.exists()
    assert "GH_TOKEN" not in process_environment(main_pid(service.unit_name))
    assert service.published_workspace() == str(service.workspace)
