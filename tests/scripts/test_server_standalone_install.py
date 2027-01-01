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

"""Packaging integration test: the server installs and starts on its own (REQ-BUG-017 AC-002).

`artalized_server` imports `artalized_pipeline` at module level, so a server installed without
the engine crash-loops at start with ``ModuleNotFoundError``. The server's own test venv pulls the
engine in through a dev dependency, which is why no unit test could see the gap. This test
installs the server package with ``uv tool install`` into an empty, isolated tool directory --
no dev group, no ``--with``, no repository venv on the path -- then imports the console-script
entry point and runs it with ``--help``.

Reverting the ``artalized-pipeline`` line in ``server/pyproject.toml`` makes this fail with
``ModuleNotFoundError: No module named 'artalized_pipeline'``.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SERVER_DIRECTORY = _REPO_ROOT / "server"
_INSTALL_TIMEOUT_SECONDS = 600
_RUN_TIMEOUT_SECONDS = 120

pytestmark = pytest.mark.skipif(shutil.which("uv") is None, reason="uv is required to install the server")


def _isolated_environment(tool_directory: Path, binary_directory: Path) -> dict[str, str]:
    """An environment with an empty uv tool directory and no inherited Python environment."""
    environment = {
        name: value
        for name, value in os.environ.items()
        if name not in {"VIRTUAL_ENV", "PYTHONPATH", "PYTHONHOME", "UV_PROJECT_ENVIRONMENT"}
    }
    environment["UV_TOOL_DIR"] = str(tool_directory)
    environment["UV_TOOL_BIN_DIR"] = str(binary_directory)
    return environment


def _run(command: list[str], environment: dict[str, str], working_directory: Path, timeout: int):
    return subprocess.run(
        command,
        env=environment,
        cwd=working_directory,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def test_server_installed_alone_imports_its_entry_point_and_runs_help(tmp_path: Path) -> None:
    tool_directory = tmp_path / "tools"
    binary_directory = tmp_path / "bin"
    fresh_working_directory = tmp_path / "fresh-cwd"
    fresh_working_directory.mkdir()
    environment = _isolated_environment(tool_directory, binary_directory)

    install = _run(
        ["uv", "tool", "install", "--force", str(_SERVER_DIRECTORY)],
        environment,
        fresh_working_directory,
        _INSTALL_TIMEOUT_SECONDS,
    )
    assert install.returncode == 0, f"uv tool install failed:\n{install.stderr}"

    tool_python = tool_directory / "artalized-server" / "bin" / "python"
    import_entry_point = _run(
        [str(tool_python), "-I", "-c", "import artalized_server.__main__"],
        environment,
        fresh_working_directory,
        _RUN_TIMEOUT_SECONDS,
    )
    assert import_entry_point.returncode == 0, (
        f"importing artalized_server.__main__ failed:\n{import_entry_point.stderr}"
    )

    help_run = _run(
        [str(binary_directory / "artalized-server"), "--help"],
        environment,
        fresh_working_directory,
        _RUN_TIMEOUT_SECONDS,
    )
    assert help_run.returncode == 0, f"artalized-server --help failed:\n{help_run.stderr}"
    assert "usage" in (help_run.stdout + help_run.stderr).lower()
