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

"""REQ-BUG-040: a registered project is found whatever state database the server uses.

A real server runs with ``--db`` on a non-default path under a throwaway ``HOME``, and the real
CLI runs as a subprocess against it, from a repository the test builds itself. The repository has
no in-repo ``.artalized/``, so only the server's project list can say which project it is.
"""

import asyncio
import json
import os
import re
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_cli.client import ServerClient
from artalized_cli.project_registration import default_config_root

from .systemd_harness import REPO_ROOT, free_port, server_python, wait_until_serving

_COMMAND_TIMEOUT_SECONDS = 120
_PIPELINE = """\
pipeline:
  id: lookup-demo
  nodes:
    begin:
      uuid: 0d6a3c1e-4b0f-4f5e-9a2b-1c7d8e9f0a11
      type: start
      run_lane: main
    say:
      uuid: 0d6a3c1e-4b0f-4f5e-9a2b-1c7d8e9f0a12
      type: script
      command: echo found
  edges:
    - from: begin
      to: say
"""


class _Setup:
    """A throwaway home, the CLI environment and the repositories built under them."""

    def __init__(self, tmp_path: Path, port: int) -> None:
        self.home = tmp_path / "home"
        self.home.mkdir()
        self.environment = {
            name: value
            for name, value in os.environ.items()
            if not name.startswith(("ARTALIZED_", "GIT_"))
        }
        self.environment["HOME"] = str(self.home)
        self.environment["ARTALIZED_SERVER_URL"] = f"ws://127.0.0.1:{port}"

    def repository(self, name: str) -> Path:
        path = self.home / "work" / name
        (path / "src").mkdir(parents=True)
        (path / "src" / "README.md").write_text("hello\n", encoding="utf-8")
        for arguments in (
            ["init", "-q"],
            ["add", "."],
            ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "initial"],
        ):
            subprocess.run(["git", "-C", str(path), *arguments], check=True, env=self.environment)
        return path.resolve()

    def linked_worktree(self, repository: Path) -> Path:
        path = self.home / "elsewhere" / "feature"
        subprocess.run(
            ["git", "-C", str(repository), "worktree", "add", "-q", "-b", "feature", str(path)],
            check=True,
            env=self.environment,
        )
        return path

    def config_root(self, repository: Path, *, alias_target: str) -> Path:
        """Create the config root ``project add`` will register, with a pipeline and an alias."""
        root = default_config_root(repository, self.home)
        (root / "pipelines").mkdir(parents=True)
        (root / "pipelines" / "lookup-demo.yaml").write_text(_PIPELINE, encoding="utf-8")
        (root / "config.json").write_text(f'{{"aliases": {{"go": "{alias_target}"}}}}')
        return root

    def register_pipeline(self, repository: Path) -> None:
        """Register the config root's pipeline, as saving it in the editor does."""

        async def _register() -> dict:
            client = ServerClient(url=self.environment["ARTALIZED_SERVER_URL"])
            await client.connect()
            try:
                return await client.request(
                    {
                        "type": "register_pipeline",
                        "workspace": str(repository),
                        "pipeline_config": ".artalized/pipelines/lookup-demo.yaml",
                    },
                    expected_types=("pipeline_registered", "error"),
                )
            finally:
                await client.disconnect()

        reply = asyncio.run(_register())
        assert reply["type"] == "pipeline_registered", reply

    def register_in_default_database(self, repository: Path, config_root: Path) -> None:
        """Write a registration into ``~/.artalized/state.db``, which the server never opens."""
        database = self.home / ".artalized" / "state.db"
        database.parent.mkdir(exist_ok=True)
        with sqlite3.connect(database) as connection:
            connection.execute(
                "CREATE TABLE IF NOT EXISTS projects (id TEXT PRIMARY KEY, name TEXT, "
                "workspace_path TEXT, ignore_mode TEXT, config_root TEXT)"
            )
            connection.execute(
                "INSERT INTO projects VALUES (?, ?, ?, 'external', ?)",
                (repository.name, repository.name, str(repository), str(config_root)),
            )
        connection.close()

    def cli(self, cwd: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys; from artalized_cli.app import main; sys.exit(main(sys.argv[1:]))",
                *arguments,
            ],
            cwd=cwd,
            env=self.environment,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_COMMAND_TIMEOUT_SECONDS,
        )


@pytest.fixture
def setup(tmp_path: Path) -> Iterator[_Setup]:
    interpreter = server_python()
    port = free_port()
    environment = _Setup(tmp_path, port)
    server_directory = tmp_path / "server"
    server_directory.mkdir()
    log = tmp_path / "server.log"
    with log.open("w") as output:
        server = subprocess.Popen(
            [
                interpreter,
                "-m",
                "artalized_server",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--db",
                str(tmp_path / "server-state.db"),
                "--no-auth",
                "--artalized-root",
                str(REPO_ROOT),
            ],
            cwd=server_directory,
            env=environment.environment,
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_until_serving(port)
            yield environment
        finally:
            server.terminate()
            server.wait(timeout=30)


def _ok(result: subprocess.CompletedProcess[str]) -> str:
    assert result.returncode == 0, f"{result.args[3:]}: {result.stdout}{result.stderr}"
    return result.stdout


def _commands(run_id: str) -> list[tuple[str, ...]]:
    return [
        ("run", "lookup-demo"),
        ("runs", "list"),
        ("runs", "status", run_id),
        ("worktrees",),
    ]


def test_registered_project_is_found_from_root_subdirectory_and_linked_worktree(
    setup: _Setup,
) -> None:
    repository = setup.repository("app")
    setup.config_root(repository, alias_target="lookup-demo")
    # A stale registration in the default database, pointing somewhere else.
    stale_root = setup.home / "stale-config"
    stale_root.mkdir()
    (stale_root / "config.json").write_text('{"aliases": {"go": "no-such-pipeline"}}')
    setup.register_in_default_database(repository, stale_root)
    _ok(setup.cli(repository, "project", "add", "."))
    setup.register_pipeline(repository)
    assert not (repository / ".artalized").exists()

    # The alias exists only in the config root the server registered. Each run is attached, so
    # it has released its worktree before the next one starts.
    started = _ok(setup.cli(repository, "run", "go"))
    assert "resolved go -> lookup-demo" in started
    run_id = re.search(r"\(run ([^)]+)\)", started).group(1)

    for location in (repository, repository / "src", setup.linked_worktree(repository)):
        for command in _commands(run_id):
            output = _ok(setup.cli(location, *command))
            if command[:2] in (("runs", "list"), ("runs", "status")):
                assert run_id in output, f"{command} from {location}: {output}"


def test_only_the_connected_server_decides_what_is_registered(setup: _Setup) -> None:
    repository = setup.repository("unknown")
    root = setup.config_root(repository, alias_target="lookup-demo")
    setup.register_in_default_database(repository, root)

    for command in _commands("some-run"):
        result = setup.cli(repository, *command)
        assert result.returncode != 0, command
        assert "error[no_project]" in result.stderr, f"{command}: {result.stderr}"


def test_listed_project_id_is_accepted_by_the_allowlist(setup: _Setup) -> None:
    repository = setup.repository("app")
    _ok(setup.cli(repository, "project", "add", "."))

    # The home is no git repository, so the listing cannot depend on one.
    listed = json.loads(_ok(setup.cli(setup.home, "project", "list", "--json")))

    # The server also lists its own home workspace.
    ids = [project["id"] for project in listed if project["workspace"] == str(repository)]
    assert len(ids) == 1, listed
    _ok(setup.cli(setup.home, "allowlist", "list", "--project", ids[0]))


def test_an_unreachable_server_is_reported_as_such(tmp_path: Path) -> None:
    # No server is started, so the home holds nothing a server would have written.
    setup = _Setup(tmp_path, free_port())
    repository = setup.repository("offline")

    for command in _commands("some-run"):
        result = setup.cli(repository, *command)
        assert result.returncode != 0, command
        assert "error[connection_failed]" in result.stderr, f"{command}: {result.stderr}"
        assert "no_project" not in result.stderr, command
