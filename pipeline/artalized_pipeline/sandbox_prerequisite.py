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

"""The extension sandbox as a first-run prerequisite: one probe, one hint.

Every `script`, `agent` and `agent_router` node runs in bubblewrap, so a
host without a usable sandbox cannot run a pipeline. The installer, `artalized doctor` and
`artalized-engine check-sandbox` all report that through this module, so they share the
engine's own probe (`sandbox_available`) and print the same distribution-specific remedy.
The hint carries no repository paths: an installed user has no checkout.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import NamedTuple

from artalized_pipeline.sandbox import sandbox_available

DEFAULT_OS_RELEASE = Path("/etc/os-release")

CONFIGURATION_DOC_URL = (
    "https://github.com/Artalized/artalized/blob/master/doc/configuration.md#extension-sandbox"
)

_FAMILY_IDENTIFIERS: tuple[tuple[str, frozenset[str]], ...] = (
    ("debian", frozenset({"debian", "ubuntu"})),
    ("fedora", frozenset({"fedora", "rhel", "centos", "rocky", "almalinux"})),
    ("arch", frozenset({"arch", "manjaro", "endeavouros"})),
)

_INSTALL_COMMANDS: dict[str, str] = {
    "debian": "sudo apt install bubblewrap",
    "fedora": "sudo dnf install bubblewrap",
    "arch": "sudo pacman -S bubblewrap",
}

_ALL_INSTALL_LINES = (
    "  Debian / Ubuntu   sudo apt install bubblewrap",
    "  Fedora / RHEL     sudo dnf install bubblewrap",
    "  Arch              sudo pacman -S bubblewrap",
)

_OS_RELEASE_LINE = re.compile(r"^(ID|ID_LIKE)=(.*)$")


class SandboxPrerequisite(NamedTuple):
    """The verdict of the sandbox probe with the remedy to show when it is unusable."""

    usable: bool
    family: str | None
    hint: str


def _read_identifiers(os_release: Path) -> set[str]:
    """Return the lowercase `ID` and `ID_LIKE` tokens of an os-release file."""
    try:
        text = os_release.read_text()
    except OSError:
        return set()
    identifiers: set[str] = set()
    for line in text.splitlines():
        match = _OS_RELEASE_LINE.match(line.strip())
        if match:
            identifiers.update(match.group(2).strip().strip("\"'").lower().split())
    return identifiers


def detect_distribution_family(os_release: Path = DEFAULT_OS_RELEASE) -> str | None:
    """Return `debian`, `fedora` or `arch` for this host, or `None` when unknown."""
    identifiers = _read_identifiers(os_release)
    detected = None
    for family, members in _FAMILY_IDENTIFIERS:
        if identifiers & members:
            detected = family
            break
    return detected


def install_command(family: str | None) -> str | None:
    """Return the command that installs bubblewrap for *family*, or `None` if unknown."""
    return _INSTALL_COMMANDS.get(family) if family else None


def prerequisite_hint(family: str | None) -> str:
    """Return the multi-line remedy shown when the extension sandbox is unusable."""
    command = install_command(family)
    install_lines = (f"  {command}",) if command else _ALL_INSTALL_LINES
    return "\n".join(
        (
            "The extension sandbox is unusable on this host, so pipelines cannot run yet.",
            "Artalized runs every script, agent, and agent_router node inside",
            "a bubblewrap sandbox.",
            "",
            "Install bubblewrap:",
            *install_lines,
            "",
            "If bubblewrap is already installed, the kernel is most likely denying",
            "unprivileged user namespaces. Check:",
            "  sysctl kernel.unprivileged_userns_clone   # must be 1, where present",
            "  sysctl user.max_user_namespaces           # must be non-zero",
            "",
            "Re-check with: artalized doctor",
            "",
            "To run extensions unconfined instead (unsafe for any workspace running",
            "untrusted packs), set:",
            "  export ARTALIZED_SANDBOX=disabled",
            "",
            f"See {CONFIGURATION_DOC_URL} for details.",
        )
    )


def check_sandbox_prerequisite(
    *, os_release: Path = DEFAULT_OS_RELEASE, refresh: bool = False
) -> SandboxPrerequisite:
    """Probe the sandbox through the engine's own probe and attach the matching hint."""
    usable = sandbox_available(refresh=refresh)
    family = detect_distribution_family(os_release)
    return SandboxPrerequisite(usable, family, prerequisite_hint(family))
