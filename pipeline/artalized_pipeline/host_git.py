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

"""Engine-side git in a work tree a sandboxed node may have written.

The engine reads work trees on the host, outside the sandbox. Git itself runs programs a
repository's own config names: ``core.fsmonitor`` on almost every index read, and the
``filter.<name>.clean`` / ``.process`` commands whenever it hashes a file. A node that can write
``.git/config`` could use either to run a program outside its sandbox. :func:`host_git_environment`
switches them off through git's environment config channel, which outranks every config file.

A caller whose command reads submodules passes ``--ignore-submodules=dirty``: git starts a second
git process in a dirty submodule and drops this channel for it.
"""

import os
import subprocess
from collections.abc import Mapping
from pathlib import Path

HOST_GIT_TIMEOUT_SECONDS = 30
_FILTER_COMMAND_SUFFIXES = (".clean", ".smudge", ".process")
# Each of these settings names a program, or starts maintenance that runs one.
_ALWAYS_OFF = (
    ("core.fsmonitor", "false"),
    ("core.hooksPath", os.devnull),
    ("core.alternateRefsCommand", "true"),
    ("gc.auto", "0"),
    ("maintenance.auto", "false"),
)


def _filter_overrides(root: Path) -> list[tuple[str, str]]:
    """Empty every content-filter command the repository's effective config declares.

    ``git config`` only reads config and runs nothing. A failure raises: the caller must not go
    on to a command that could then run an unlisted filter.
    """
    listing = subprocess.run(
        ["git", "-C", str(root), "config", "-z", "--name-only", "--get-regexp", r"^filter\."],
        capture_output=True,
        text=True,
        timeout=HOST_GIT_TIMEOUT_SECONDS,
        check=False,
    )
    if listing.returncode not in (0, 1):  # 1: no key matches
        raise OSError(f"cannot read the git config of {root}: {listing.stderr.strip()}")
    overrides: dict[str, str] = {}
    for key in filter(None, listing.stdout.split("\0")):
        name = key.rpartition(".")[0]
        overrides.update({f"{name}{suffix}": "" for suffix in _FILTER_COMMAND_SUFFIXES})
        overrides[f"{name}.required"] = "false"
    return list(overrides.items())


def host_git_environment(root: Path, base: Mapping[str, str] | None = None) -> dict[str, str]:
    """The environment for one git command in *root* that runs no program the repository names.

    Starts from *base*, the process environment by default.
    """
    inherited = os.environ if base is None else base
    environment = {**inherited, "GIT_NO_LAZY_FETCH": "1", "GIT_OPTIONAL_LOCKS": "0"}
    try:
        count = int(environment.get("GIT_CONFIG_COUNT") or 0)
    except ValueError:
        count = 0
    for key, value in (*_ALWAYS_OFF, *_filter_overrides(root)):
        environment[f"GIT_CONFIG_KEY_{count}"] = key
        environment[f"GIT_CONFIG_VALUE_{count}"] = value
        count += 1
    environment["GIT_CONFIG_COUNT"] = str(count)
    return environment


def host_git_output(root: Path, *args: str, stdin_text: str | None = None) -> str | None:
    """The stdout of ``git <args>`` in *root* without repository-named programs, ``None`` on failure."""
    try:
        completed = subprocess.run(
            ["git", "-C", str(root), *args],
            env=host_git_environment(root),
            input=stdin_text,
            capture_output=True,
            text=True,
            timeout=HOST_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    return completed.stdout if completed.returncode == 0 else None
