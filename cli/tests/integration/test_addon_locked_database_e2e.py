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

"""REQ-BUG-047: the CLI shows why a release or registration was refused on a locked database.

The server answers only after it has waited for the write lock, so the CLI has to wait longer.
A real server and the real CLI run with their own time limits, which a fake would hide.
"""

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest
import websockets

from .systemd_harness import REPO_ROOT, free_port, server_python, wait_until_serving

IDENTITY = "atlas@addons.example"


async def _session_token(url: str) -> str:
    """Return a stored session, so that the CLI needs no write to connect."""
    async with websockets.connect(url) as ws:
        await ws.send(json.dumps({"type": "resume"}))
        return json.loads(await asyncio.wait_for(ws.recv(), timeout=15))["session_token"]


def _addon(
    environment: dict[str, str], home: Path, *arguments: str
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from artalized_cli.app import main; sys.exit(main(sys.argv[1:]))",
            "addon",
            *arguments,
        ],
        cwd=home,
        env=environment,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=120,
    )


@pytest.mark.parametrize("action", ["release", "register"])
def test_the_refusal_of_a_locked_database_reaches_the_user(tmp_path: Path, action: str) -> None:
    home = tmp_path / "home"
    (home / ".artalized").mkdir(parents=True)
    database = tmp_path / "server-state.db"
    port = free_port()
    url = f"ws://127.0.0.1:{port}"
    environment = {
        name: value for name, value in os.environ.items() if not name.startswith("ARTALIZED_")
    }
    environment |= {"HOME": str(home), "ARTALIZED_SERVER_URL": url}
    command = [server_python(), "-m", "artalized_server", "--host", "127.0.0.1"]
    command += ["--port", str(port), "--db", str(database), "--no-auth"]
    command += ["--artalized-root", str(REPO_ROOT)]
    with (tmp_path / "server.log").open("w") as log:
        server = subprocess.Popen(
            command, cwd=home, env=environment, stdout=log, stderr=subprocess.STDOUT
        )
        try:
            wait_until_serving(port)
            token = asyncio.run(_session_token(url))
            (home / ".artalized" / "config.toml").write_text(
                f'[auth]\nsession_token = "{token}"\n', encoding="utf-8"
            )
            for step in ("register", "unregister"):
                assert _addon(environment, home, step, IDENTITY).returncode == 0
            with closing(sqlite3.connect(database)) as other:
                other.execute("BEGIN IMMEDIATE")
                result = _addon(environment, home, action, IDENTITY)
        finally:
            server.terminate()
            server.wait(timeout=30)
    assert result.returncode != 0
    assert "error[addon_sessions_not_removed]" in result.stderr, result.stderr
    assert "Traceback" not in result.stderr
