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

"""Name the GitHub repository behind a workspace origin, for ``gh`` in a sandboxed node (REQ-SECURITY-016).

``gh`` finds its repository in the remote URLs git reports and looks up an SSH host alias in the
owner's ``~/.ssh/config``. A sandboxed node has neither: the engine routes its origin through the git
broker and binds no SSH configuration. ``gh`` then stops with "none of the git remotes configured for
this repository point to a known GitHub host". The engine therefore names the repository in
``GH_REPO``, which ``gh`` reads first. The value holds no secret.
"""

import re
import subprocess
from pathlib import Path
from urllib.parse import urlsplit

from .git_publish_broker import operator_ssh_command, parse_origin_url

GITHUB_CLI = "gh"
REPOSITORY_ENV_VAR = "GH_REPO"
_GITHUB_HOST = "github.com"
# GitHub also answers SSH on port 443, under a host name of its own.
_GITHUB_SSH_HOSTS = frozenset({_GITHUB_HOST, "ssh.github.com"})
_REPOSITORY_PATH = re.compile(r"^/?(?P<repository>[\w.-]+/[\w.-]+?)(?:\.git)?/?$", re.ASCII)
_SSH_CONFIG_TIMEOUT_SECONDS = 10


def _resolved_ssh_host(destination: str) -> str:
    """The host name the owner's SSH configuration gives ``destination``; empty when ``ssh`` cannot say.

    ``ssh -G`` prints the configuration it would use and opens no connection.
    """
    try:
        completed = subprocess.run(
            [*operator_ssh_command(), "-G", "--", destination],
            capture_output=True,
            text=True,
            check=False,
            timeout=_SSH_CONFIG_TIMEOUT_SECONDS,
            stdin=subprocess.DEVNULL,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return ""
    if completed.returncode != 0:
        return ""
    settings = (line.partition(" ") for line in completed.stdout.splitlines())
    return next((value.strip().lower() for key, _, value in settings if key == "hostname"), "")


def _is_github_ssh_host(destination: str) -> bool:
    host = destination.rpartition("@")[2].lower()
    return host in _GITHUB_SSH_HOSTS or _resolved_ssh_host(destination) in _GITHUB_SSH_HOSTS


def _repository_name(path: str) -> str | None:
    named = _REPOSITORY_PATH.match(path)
    return named.group("repository") if named is not None else None


def github_repository(origin_url: str) -> str | None:
    """Return ``owner/name`` of the github.com repository ``origin_url`` reaches, or ``None`` when it is not one."""
    try:
        parts = urlsplit(origin_url.strip())
        if parts.scheme.lower() == "https":
            return _repository_name(parts.path) if parts.hostname == _GITHUB_HOST else None
        target = parse_origin_url(origin_url, Path("/"))
    except ValueError:  # an origin that is no valid URL, or that the broker does not support
        return None
    repository = _repository_name(target.path) if target.kind == "ssh" else None
    return repository if repository and _is_github_ssh_host(target.host) else None
