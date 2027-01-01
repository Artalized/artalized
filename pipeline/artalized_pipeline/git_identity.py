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

"""The owner's git name and email, for the commits a sandboxed step makes.

A sandbox does not hold the owner's home directory, so git in it has no global configuration and a
commit fails with "Author identity unknown" unless the repository itself names an author. The engine
reads ``user.name`` and ``user.email``, and nothing else, from the owner's global configuration and
hands them to the step as git's *system* configuration. That is git's weakest level: an identity in
the repository, or in the step's own ``~/.gitconfig``, still wins.
"""

import os
import subprocess
from pathlib import Path

GIT_CONFIG_SYSTEM_VAR = "GIT_CONFIG_SYSTEM"
_IDENTITY_KEYS = ("user.name", "user.email")
_READ_TIMEOUT_SECONDS = 10


def owner_git_identity(repository: Path) -> dict[str, str]:
    """Return ``user.name`` and ``user.email`` of the owner's global git config, where set.

    Git runs in ``repository`` so that an ``includeIf`` on the repository's place applies.
    """
    try:
        listing = subprocess.run(
            [
                "git",
                "-C",
                str(repository),
                "config",
                "--global",
                "--includes",
                "-z",
                "--get-regexp",
                r"^user\.(name|email)$",
            ],
            capture_output=True,
            text=True,
            timeout=_READ_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return {}
    identity: dict[str, str] = {}
    for entry in filter(None, listing.stdout.split("\0") if listing.returncode == 0 else ()):
        key, _, value = entry.partition("\n")
        if key in _IDENTITY_KEYS and value:
            identity[key] = value
    return identity


def write_identity_config(directory: Path, identity: dict[str, str]) -> Path:
    """Write ``identity`` as a git config file in ``directory`` and return its path.

    The file is replaced in one step, because the steps of a run can start at the same time.
    """
    target = directory / "gitconfig"
    lines = ["[user]"]
    for key in _IDENTITY_KEYS:
        if key in identity:
            lines.append(f"\t{key.removeprefix('user.')} = {_quoted(identity[key])}")
    content = "\n".join(lines) + "\n"
    if not target.is_file() or target.read_text(encoding="utf-8") != content:
        temporary = directory / f"gitconfig.{os.getpid()}.{os.urandom(4).hex()}"
        temporary.write_text(content, encoding="utf-8")
        temporary.replace(target)
    return target


def _quoted(value: str) -> str:
    """Quote ``value`` the way git's config syntax reads it back unchanged."""
    escaped = (
        value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\t", "\\t")
    )
    return f'"{escaped}"'
