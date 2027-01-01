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

"""Per-project node credentials read from two optional ``credentials.env`` files.

* The project's external configuration root
  (``~/.artalized/projects/<project-config-dir>/credentials.env``), outside the workspace.
* The workspace's own ``<workspace>/.artalized/credentials.env``.

Both are read when present and both override the server-environment value of the same
name for runs in that project, so one server can serve projects that need different
accounts. On a key present in both, the workspace file wins. Each file must be mode 0600
or stricter; the workspace file must additionally be ignored by git, so a token cannot be
committed. Values are never logged.
"""

import logging
import stat
import subprocess
from pathlib import Path

from .config_root import config_root, default_config_root, is_external
from .host_git import host_git_environment
from .node_capabilities import NODE_CREDENTIAL_ALLOWLIST

PROJECT_CREDENTIALS_FILENAME = "credentials.env"

_LOGGER = logging.getLogger(__name__)
_GROUP_AND_WORLD_BITS = stat.S_IRWXG | stat.S_IRWXO
_GIT_CHECK_IGNORE_NOT_IGNORED = 1


class ProjectCredentialsError(ValueError):
    """A project credentials file cannot be trusted or read."""


def external_credentials_path(workspace_root: str | Path) -> Path | None:
    """Return the external-root credentials path, or None when the root is the workspace default."""
    root = config_root(workspace_root)
    if not is_external(workspace_root, root):
        return None
    return root / PROJECT_CREDENTIALS_FILENAME


def workspace_credentials_path(workspace_root: str | Path) -> Path:
    return default_config_root(workspace_root) / PROJECT_CREDENTIALS_FILENAME


def _parse_assignments(text: str) -> dict[str, str]:
    assignments: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        assignments[key.strip()] = value.strip()
    return assignments


def _refuse_loose_permissions(path: Path) -> None:
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & _GROUP_AND_WORLD_BITS:
        raise ProjectCredentialsError(
            f"{path} is accessible to group or others (mode {mode:04o}); run `chmod 600 {path}`"
        )


def _refuse_unless_git_ignored(path: Path, workspace_root: str | Path) -> None:
    """Refuse a workspace credentials file that git would track; a non-repository is fine."""
    try:
        result = subprocess.run(
            ["git", "check-ignore", "-q", str(path)],
            cwd=workspace_root,
            capture_output=True,
            check=False,
            env=host_git_environment(Path(workspace_root)),
        )
    except OSError:
        return
    if result.returncode == _GIT_CHECK_IGNORE_NOT_IGNORED:
        raise ProjectCredentialsError(
            f"{path} is not ignored by git, so its tokens could be committed; add "
            f"`.artalized/credentials.env` to .gitignore or .git/info/exclude"
        )


def _read_allowlisted(path: Path) -> dict[str, str]:
    try:
        assignments = _parse_assignments(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError) as error:
        raise ProjectCredentialsError(f"{path} cannot be read: {error}") from error

    honored: dict[str, str] = {}
    for key, value in assignments.items():
        if key in NODE_CREDENTIAL_ALLOWLIST:
            honored[key] = value
        else:
            _LOGGER.warning("%s: ignoring key %s, not a node credential name", path, key)
    return honored


def load_project_credentials(workspace_root: str | Path) -> dict[str, str]:
    """Return the allowlisted credential overrides declared for the workspace's project.

    The workspace file wins over the external-root file on a shared key.

    Raises:
        ProjectCredentialsError: A file is group- or world-accessible (mode must be 0600
            or stricter), the workspace file is not git-ignored, or a file cannot be read.
    """
    credentials: dict[str, str] = {}
    external_path = external_credentials_path(workspace_root)
    if external_path is not None and external_path.is_file():
        _refuse_loose_permissions(external_path)
        credentials.update(_read_allowlisted(external_path))

    workspace_path = workspace_credentials_path(workspace_root)
    if workspace_path.is_file():
        _refuse_loose_permissions(workspace_path)
        _refuse_unless_git_ignored(workspace_path, workspace_root)
        credentials.update(_read_allowlisted(workspace_path))
    return credentials
