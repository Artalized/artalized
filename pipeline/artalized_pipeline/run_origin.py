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

"""Read the workspace origin URL the git publish broker will be pinned to (REQ-SECURITY-012).

The value is read once, when a run starts, and persisted on the run record. A
node's workspace configuration is writable by the node, so anything read later
could have been redirected; the captured value is the only origin the broker
ever talks to.
"""

import os
import subprocess
from pathlib import Path

_ORIGIN_URL_KEY = "remote.origin.url"
_GIT_TIMEOUT_SECONDS = 15


def read_workspace_origin_url(workspace: Path) -> str | None:
    """Return ``remote.origin.url`` of ``workspace``'s git configuration, or ``None``.

    Reads the raw configured value for exactly one key: ``git config --get``
    applies no ``url.*.insteadOf`` rewrite, runs no hook and no configured
    command, and the system configuration is skipped. ``None`` covers a
    directory that is not a checkout, a checkout without an ``origin`` remote
    and a failed read.
    """
    result_url: str | None = None
    if workspace.is_dir():
        environment = {**os.environ, "GIT_CONFIG_NOSYSTEM": "1"}
        try:
            completed = subprocess.run(
                ["git", "-C", str(workspace), "config", "--get", _ORIGIN_URL_KEY],
                capture_output=True,
                check=False,
                timeout=_GIT_TIMEOUT_SECONDS,
                env=environment,
            )
        except (OSError, subprocess.SubprocessError):
            completed = None
        if completed is not None and completed.returncode == 0:
            result_url = completed.stdout.decode(errors="replace").strip() or None
    return result_url
