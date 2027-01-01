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

"""Runs test code in a transient systemd user unit, where control groups can be created.

The test process itself usually runs in a group it may not divide, and inside a pipeline step it
also carries an address-space cap. A process started by the user manager has neither problem.
"""

from __future__ import annotations

import functools
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
_PROBE_TIMEOUT_SECONDS = 20
_DRIVER_TIMEOUT_SECONDS = 120

# The driver assigns `result`; the wrapper hands it back as JSON.
_DRIVER_TEMPLATE = """
import json, sys
from pathlib import Path
sys.path[:0] = {import_path!r}
{enter}
{body}
Path({result_path!r}).write_text(json.dumps(result))
"""
_ENTER = (
    "from artalized_pipeline.memory_control_group import enter_server_group\n"
    "refusal = enter_server_group()\n"
    "assert refusal is None, refusal"
)


def _manager_environment() -> dict[str, str]:
    runtime_directory = os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"
    return {**os.environ, "XDG_RUNTIME_DIR": runtime_directory}


@functools.cache
def delegated_unit_available() -> bool:
    """Whether a transient unit can be started through the systemd user manager."""
    if shutil.which("systemd-run") is None:
        return False
    try:
        probe = subprocess.run(
            ["systemd-run", "--user", "--wait", "-q", "-p", "Delegate=yes", "true"],
            env=_manager_environment(),
            capture_output=True,
            timeout=_PROBE_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return probe.returncode == 0


requires_delegated_unit = pytest.mark.skipif(
    not delegated_unit_available(), reason="no systemd user manager to start a delegated unit"
)


def run_in_unit(
    directory: Path,
    body: str,
    *,
    environment: Mapping[str, str] | None = None,
    delegated: bool = True,
    properties: Mapping[str, str] | None = None,
) -> Any:
    """Run ``body`` as Python in a transient unit and return what it assigned to ``result``.

    In a delegated unit the code runs after the process entered the server group. ``properties``
    are further systemd properties of the unit.
    """
    script = directory / "driver.py"
    result_path = directory / "driver-result.json"
    result_path.unlink(missing_ok=True)
    script.write_text(
        _DRIVER_TEMPLATE.format(
            import_path=[str(_PACKAGE_ROOT), *sys.path],
            enter=_ENTER if delegated else "",
            body=body,
            result_path=str(result_path),
        )
    )
    variables = {"PATH": os.environ["PATH"], "HOME": str(directory), **(environment or {})}
    command = ["systemd-run", "--user", "--wait", "--pipe", "-q", "-p", "OOMPolicy=continue"]
    command += ["-p", f"Delegate={'yes' if delegated else 'no'}"]
    command += [
        "-p",
        f"RuntimeMaxSec={_DRIVER_TIMEOUT_SECONDS}",
        "-p",
        f"WorkingDirectory={directory}",
    ]
    for name, value in (properties or {}).items():
        command += ["-p", f"{name}={value}"]
    command += [f"--setenv={name}={value}" for name, value in variables.items()]
    completed = subprocess.run(
        [*command, sys.executable, str(script)],
        env=_manager_environment(),
        capture_output=True,
        text=True,
        timeout=_DRIVER_TIMEOUT_SECONDS + _PROBE_TIMEOUT_SECONDS,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return json.loads(result_path.read_text())
