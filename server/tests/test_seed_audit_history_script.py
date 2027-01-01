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

"""demo/scripts/seed_audit_history.py, run as demo/init.sh runs it: a real subprocess."""

from __future__ import annotations

import socket
import subprocess
import sys
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "seed_audit_history.py"


def _unused_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_an_unreachable_server_is_one_clear_error_line_not_a_traceback(tmp_path: Path) -> None:
    """bug-010: demo/init.sh runs this under `set -e`; the failure must say what to do."""
    url = f"ws://127.0.0.1:{_unused_port()}"

    completed = subprocess.run(
        [
            sys.executable,
            str(_SCRIPT),
            "--url",
            url,
            "--workspace",
            str(tmp_path),
            "--db",
            str(tmp_path / "state.db"),
            "--pipeline-config",
            "deep-audit-target.yaml",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert completed.returncode != 0
    assert "Traceback" not in completed.stderr
    error_lines = completed.stderr.strip().splitlines()
    assert len(error_lines) == 1, completed.stderr
    assert url in error_lines[0]
    assert "--url" in error_lines[0]
    assert "demo/launch.sh" in error_lines[0]
