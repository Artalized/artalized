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

"""The system's `python3` as a first-run prerequisite: one lookup, one hint.

A script file with a `#!/usr/bin/env python3` shebang gets the `python3` of the sandbox's own
`PATH`, never the Python that uv or pipx installed Artalized into. A minimal host can lack one,
and such a step then fails in the middle of a run. `artalized doctor` and `artalized-engine
check-sandbox`, which the installer runs, report that beforehand through this module.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import NamedTuple

from artalized_pipeline.sandbox import SANDBOX_SYSTEM_PATH
from artalized_pipeline.sandbox_prerequisite import DEFAULT_OS_RELEASE, detect_distribution_family

_INSTALL_COMMANDS: dict[str, str] = {
    "debian": "sudo apt install python3",
    "fedora": "sudo dnf install python3",
    "arch": "sudo pacman -S python",
}

_ALL_INSTALL_LINES = (
    "  Debian / Ubuntu   sudo apt install python3",
    "  Fedora / RHEL     sudo dnf install python3",
    "  Arch              sudo pacman -S python",
)


class PythonPrerequisite(NamedTuple):
    """The `python3` that script files get, or `None` with the remedy to show."""

    path: str | None
    hint: str


def python_prerequisite_hint(family: str | None) -> str:
    """Return the multi-line remedy shown when the system has no `python3`."""
    command = _INSTALL_COMMANDS.get(family) if family else None
    install_lines = (f"  {command}",) if command else _ALL_INSTALL_LINES
    return "\n".join(
        (
            "This system has no python3, so pipeline steps written in Python cannot run yet.",
            "The Python that Artalized itself runs on is not available to them.",
            "",
            "Install Python:",
            *install_lines,
            "",
            "Re-check with: artalized doctor",
        )
    )


def check_python_prerequisite(
    *, os_release: Path = DEFAULT_OS_RELEASE, search_path: str = SANDBOX_SYSTEM_PATH
) -> PythonPrerequisite:
    """Look `python3` up where a sandboxed script finds it and attach the matching hint."""
    return PythonPrerequisite(
        shutil.which("python3", path=search_path),
        python_prerequisite_hint(detect_distribution_family(os_release)),
    )
