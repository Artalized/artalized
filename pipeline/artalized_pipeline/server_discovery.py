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

"""Where a server and its systemd service leave what other programs find them by.

The one owner of the record paths, the test for a checkout root, the bounded walk to
``dev.json`` and the format of the workspace in the service's unit. The server, which writes the
records, imports them from here, and so do the CLI and the engine's memory-limit verdict, which
read them.
"""

from __future__ import annotations

from pathlib import Path

DEV_RECORD = Path(".artalized/dev.json")
"""The server record of a workspace, relative to a directory of its checkout."""

REGISTERED_SERVICE_RECORD = Path(".artalized/registered-service.json")
"""The per-user record of the registered service, relative to the home directory."""

CONFIG_DIR_FLAG = "--config-dir"
"""The server flag that pins a service to a workspace."""

SYSTEMD_UNIT_NAME = "artalized-server.service"
SYSTEMD_UNIT_DIRECTORY = Path(".config/systemd/user")
"""Where the user's systemd units are, relative to the home directory."""


def is_git_workspace_root(directory: Path) -> bool:
    """Whether *directory* is the root of a git checkout.

    A ``.git`` file marks a linked worktree. A ``.git`` directory counts only with the ``HEAD``
    every repository has, because other tools leave a bare ``.git`` folder behind, and one in
    the home directory made the registered service start as that folder's own server.
    """
    marker = directory / ".git"
    return marker.is_file() or (marker / "HEAD").is_file()


def find_workspace_root(start: Path) -> Path | None:
    """Return the nearest ancestor of ``start`` that is a git checkout, else ``None``.

    Both layouts count: a main checkout and a linked worktree. No git binary is required.
    ``start`` is walked as given: resolve it first, or a symbolic link hides its checkout.
    """
    candidates = (start, *start.parents)
    return next((path for path in candidates if is_git_workspace_root(path)), None)


def find_dev_config_paths(start: Path, workspace_root: Path) -> list[Path]:
    """Return every ``.artalized/dev.json`` from ``start`` up to ``workspace_root``.

    Nearest first, workspace root inclusive. Returning the full list rather than the
    first hit is what lets the caller skip an unreadable or malformed file and keep
    looking, instead of treating one bad file as "no server discovered".
    """
    found: list[Path] = []
    for directory in (start, *start.parents):
        record = directory / DEV_RECORD
        if record.is_file():
            found.append(record)
        if directory == workspace_root:
            break
    return found


def quote_unit_value(value: str) -> str:
    """Quote one word of a unit: systemd splits on spaces and expands ``%`` specifiers."""
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
    return f'"{escaped}"'


def unquote_unit_value(text: str) -> str:
    """Reverse :func:`quote_unit_value` for a value read back from the unit."""
    stripped = text.strip()
    if len(stripped) >= 2 and stripped.startswith('"') and stripped.endswith('"'):
        stripped = stripped[1:-1]
    return stripped.replace("%%", "%").replace('\\"', '"').replace("\\\\", "\\")


def workspace_in_unit(unit_text: str) -> Path | None:
    """Return the workspace the ExecStart of a systemd unit passes, if any."""
    workspace: Path | None = None
    for line in unit_text.splitlines():
        _command, flag, argument = line.partition(f" {CONFIG_DIR_FLAG} ")
        if line.startswith("ExecStart=") and flag:
            workspace = Path(unquote_unit_value(argument))
    return workspace
