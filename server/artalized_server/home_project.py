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

"""The home project: the fixed registration for pipelines that belong to no project.

The home project's workspace is a dedicated directory below the operator's home
(`~/.artalized/home/workspace/`), never the home directory itself. A run in it is
sandboxed to that one directory like any other project's run, so nothing else in
the operator's home is reachable. The registry therefore refuses the operator's
home directory, `/` and every ancestor of home as a workspace for any project.
"""

import os
from pathlib import Path

HOME_PROJECT_NAME = "home"
HOME_WORKSPACE_RELATIVE_PATH = Path(".artalized") / "home" / "workspace"


class RefusedWorkspaceError(ValueError):
    """A project may not be registered at the requested workspace path."""

    def __init__(self, workspace_path: str, reason: str) -> None:
        super().__init__(f"workspace {workspace_path!r} is refused: {reason}")
        self.workspace_path = workspace_path
        self.reason = reason


class HomeProjectImmutableError(RuntimeError):
    """The home project cannot be renamed or removed."""

    def __init__(self, action: str) -> None:
        super().__init__(f"The home project cannot be {action}")
        self.action = action


def operator_home_directory(home_directory: Path | None = None) -> str:
    """Return the canonical operator home, resolving the ambient one when not injected."""
    return os.path.realpath(home_directory if home_directory is not None else Path.home())


def home_workspace_path(home_directory: Path | None = None) -> str:
    """Return the canonical home-project workspace path; the directory may not exist yet."""
    return os.path.realpath(
        Path(operator_home_directory(home_directory)) / HOME_WORKSPACE_RELATIVE_PATH
    )


def refused_workspace_reason(workspace_path: str, home_directory: Path | None = None) -> str | None:
    """Return why `workspace_path` may not host a project, or None when it may.

    The path is canonicalized first, so symlink and trailing-slash spellings of
    a refused location are refused too. Descendants of home are accepted.
    """
    canonical = os.path.realpath(workspace_path)
    operator_home = operator_home_directory(home_directory)
    reason: str | None = None
    if canonical == os.path.sep:
        reason = "the filesystem root cannot be a workspace"
    elif canonical == operator_home:
        reason = "the operator home directory cannot be a workspace"
    elif operator_home.startswith(canonical.rstrip(os.path.sep) + os.path.sep):
        reason = "an ancestor of the operator home directory cannot be a workspace"
    return reason
