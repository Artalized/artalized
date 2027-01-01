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

"""demo/launch.sh reports the port of the server it just started."""

import os
import shutil
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
STALE_PORT = 1111
LIVE_PORT = 4242


def _write(path: Path, content: str, executable: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    if executable:
        path.chmod(0o755)


def _stub_checkout(root: Path) -> Path:
    """A checkout holding the real launcher and stubs for everything it calls."""
    launcher = root / "demo" / "launch.sh"
    launcher.parent.mkdir(parents=True)
    shutil.copy(REPO_ROOT / "demo" / "launch.sh", launcher)
    for script in ("stop_dev_server.py", "personal_pack_demo.py", "worktree_source_path.py"):
        _write(root / "demo" / "scripts" / script, "")
    _write(root / "demo" / "init.sh", "exit 0\n")
    _write(root / "server" / ".keep", "")
    _write(root / ".venv" / "bin" / "artalized-engine", "#!/bin/sh\n", executable=True)
    # A server that takes a moment to bind, as the real one does.
    _write(
        root / ".venv" / "bin" / "python",
        "#!/bin/sh\nsleep 1\n"
        f"echo 'Artalized server running on ws://127.0.0.1:{LIVE_PORT}'\n",
        executable=True,
    )
    return launcher


def test_port_of_a_previous_run_is_not_reported(tmp_path: Path) -> None:
    launcher = _stub_checkout(tmp_path)
    _write(
        tmp_path / ".artalized" / "server.log",
        f"Artalized server running on ws://127.0.0.1:{STALE_PORT}\n",
    )

    result = subprocess.run(
        ["bash", str(launcher), "--no-auth", "--no-flutter"],
        capture_output=True,
        text=True,
        timeout=60,
        env={**os.environ, "ARTALIZED_PERSONAL_PACK_SOURCE": str(tmp_path / "packs")},
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert f"port {LIVE_PORT}" in result.stdout
    assert f"port {STALE_PORT}" not in result.stdout
