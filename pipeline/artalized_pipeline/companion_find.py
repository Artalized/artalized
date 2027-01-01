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

"""Run a pack's companion-directory ``find`` and settings ``resolve`` commands (REQ-PIPELINE-141, REQ-PIPELINE-146).

A ``config_sources`` companion location names a command the pack declares; its output is the
directory that holds the companion file. The platform never hard-codes where a tool keeps that
directory, so the command is the pack's, run behind the same boundary a ``script`` node runs
behind: the workspace as working directory, no network, none of the engine's environment (the
sandbox's allowlisted one, or the same allowlist when an operator disabled confinement), the
operator's sandbox ceilings with a short wall-clock bound, and a scratch ``HOME`` that is not the
user's. A command therefore prints a path it can compute from the workspace; it cannot name the
user's home directory through ``$HOME``.

The pack that declares the command is trusted with where its configuration lives: the platform then
reads the one JSON file the location names in the printed directory (outside the sandbox, as it
reads every declared configuration file) and keeps only the values of the keys the pack maps.

A ``resolve`` command runs behind the same boundary and prints the settings' values itself, so the
tool's own resolution is the one the run records.

Both commands may use the declaring pack's own files: the pack root is readable (never writable)
inside the sandbox and ``ARTALIZED_PACK_ROOT`` names it, as it does for a script node.
"""

import json
import tempfile
from dataclasses import replace
from pathlib import Path

from .config_sources import ConfigSourcesError
from .engine_config import load_sandbox_settings
from .sandbox import SandboxError, SandboxPolicy, run_extension

PACK_ROOT_ENV_VAR = "ARTALIZED_PACK_ROOT"

#: A find command only prints a path; anything slower is a hung command, not a slow lookup.
FIND_TIMEOUT_SECONDS = 30.0


def _printed_directory(command: str, stdout: str) -> Path:
    """The absolute directory a find command printed, or raise naming the command."""
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    if len(lines) != 1 or "\x00" in lines[0] or not Path(lines[0]).is_absolute():
        raise ConfigSourcesError(
            f"config_sources companion find command {command!r} must print one absolute "
            f"directory path; it printed {stdout.strip()[:200]!r}"
        )
    return Path(lines[0])


def _run_pack_command(
    command: str, workspace_root: Path, label: str, pack_root: Path | None = None
) -> str:
    """Run a pack-declared *command* behind the script-node boundary and return its stdout.

    A *pack_root* is made readable and exported as ``ARTALIZED_PACK_ROOT``.

    Raises:
        ConfigSourcesError: the command cannot run, exits non-zero or runs past
            :data:`FIND_TIMEOUT_SECONDS`; the message names *label* and the command.
    """
    try:
        settings = load_sandbox_settings(workspace_root)
    except ValueError as exc:
        raise ConfigSourcesError(f"{label} {command!r} could not run: {exc}") from exc
    with tempfile.TemporaryDirectory(prefix="artalized_find_") as home_dir:
        try:
            completed = run_extension(
                ["/bin/sh", "-c", command],
                SandboxPolicy.for_execution(
                    workspace_root,
                    home_dir=Path(home_dir),
                    readable_paths=(pack_root,) if pack_root is not None else (),
                    env={PACK_ROOT_ENV_VAR: str(pack_root)} if pack_root is not None else None,
                    limits=replace(settings.limits, wall_clock_seconds=FIND_TIMEOUT_SECONDS),
                ),
                enforced=settings.enforced,
            )
        except (SandboxError, OSError, ValueError) as exc:
            raise ConfigSourcesError(f"{label} {command!r} could not run: {exc}") from exc
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip().splitlines()
        raise ConfigSourcesError(
            f"{label} {command!r} exited {completed.returncode}: "
            f"{detail[-1] if detail else 'no output'}"
        )
    return completed.stdout


def find_companion_directory(
    command: str, workspace_root: Path, pack_root: Path | None = None
) -> Path:
    """Run *command* with *workspace_root* as working directory and return the directory it prints.

    Raises:
        ConfigSourcesError: the command cannot run, exits non-zero, runs past
            :data:`FIND_TIMEOUT_SECONDS`, or does not print one absolute path. The run
            is refused before any node is scheduled, so a pack never reads a layer it
            could not locate as if it were absent.
    """
    stdout = _run_pack_command(
        command, workspace_root, "config_sources companion find command", pack_root
    )
    return _printed_directory(command, stdout)


def resolve_settings_command(
    command: str, workspace_root: Path, pack_root: Path | None = None
) -> dict[str, object]:
    """Run a pack's ``resolve`` *command* and return the JSON object it prints, keyed by setting id.

    Raises:
        ConfigSourcesError: the command fails (see :func:`_run_pack_command`) or its stdout is
            not one JSON object. The run is refused, never read from the declared files instead.
    """
    label = "config_sources resolve command"
    stdout = _run_pack_command(command, workspace_root, label, pack_root)
    try:
        printed = json.loads(stdout)
    except ValueError:
        printed = None
    if not isinstance(printed, dict):
        raise ConfigSourcesError(
            f"{label} {command!r} must print one JSON object; it printed {stdout.strip()[:200]!r}"
        )
    return printed
