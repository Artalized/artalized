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

from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from artalized_pipeline.platform_version import installed_platform_version

from .config_root import config_root


def _resolve_platform_version() -> str:
    """The Artalized platform version this server was installed at, read from installed
    distribution metadata rather than a hand-copied literal.

    A release installs the server, the engine and the CLI as one `artalized` distribution, so
    the server, the engine and the CLI all report that one version; a development checkout
    falls back to the `artalized-server` distribution, whose pyproject.toml
    scripts/release.py::bump_all moves in lockstep with every other component. Falls back to
    "0.0.0+unknown" for a source run with no distribution metadata at all.
    """
    return installed_platform_version("artalized-server")


EXPECTED_ARTALIZED_VERSION = _resolve_platform_version()


class ConfigState(str, Enum):
    """Inspection outcome for a workspace's `.artalized/` directory."""

    MISSING = "missing"
    UNDEPLOYED = "undeployed"
    VALID = "valid"
    CORRUPT = "corrupt"
    OUTDATED = "outdated"


@dataclass
class ConfigInspection:
    """Result of inspecting a `.artalized/` directory for dispatch decisions.

    `details` is populated for `CORRUPT` and `OUTDATED` so the error response
    carries a human-readable diagnostic; it is `None` for `MISSING`,
    `UNDEPLOYED` and `VALID`.
    """

    state: ConfigState
    details: str | None = None


# Files that `artalized deploy` always writes. A well-formed `.artalized/`
# directory carries all of them; when at least one is present, any missing entry
# marks the configuration as `CORRUPT`. Kept in lockstep with pipeline/artalized_pipeline/workspace.py's generated set.
_REQUIRED_GENERATED_FILES = (
    "VERSION",
    "schemas/pipeline.schema.json",
    "scripts/check-version.sh",
)


def inspect_artalized_config(
    workspace_root: Path,
    expected_version: str = EXPECTED_ARTALIZED_VERSION,
) -> ConfigInspection:
    """Classify a workspace's `.artalized/` directory into a dispatch state.

    Returns one of five states:

    - `MISSING`: the directory does not exist or is empty — init path.
    - `UNDEPLOYED`: the directory holds authored content but none of the
      generated files (never deployed) — init path.
    - `VALID`: all generated files present and `VERSION` matches expected.
    - `CORRUPT`: some but not all generated files present, or a file is
      unreadable; client must repair.
    - `OUTDATED`: directory parseable but `VERSION` differs from expected.

    Args:
        workspace_root: Root of the target workspace (may contain `.artalized/`).
        expected_version: Running Artalized version to compare `VERSION` against.

    Returns:
        A `ConfigInspection` with `state` and optional human-readable `details`.
    """
    artalized_dir = config_root(workspace_root)
    if not artalized_dir.exists():
        return ConfigInspection(state=ConfigState.MISSING)
    # `iterdir` raises if `.artalized` is a file rather than a directory;
    # treat that as corruption rather than a silent MISSING.
    if not artalized_dir.is_dir():
        return ConfigInspection(
            state=ConfigState.CORRUPT,
            details=".artalized exists but is not a directory",
        )
    if not any(artalized_dir.iterdir()):
        return ConfigInspection(state=ConfigState.MISSING)

    if not any((artalized_dir / required).is_file() for required in _REQUIRED_GENERATED_FILES):
        return ConfigInspection(state=ConfigState.UNDEPLOYED)

    for required in _REQUIRED_GENERATED_FILES:
        if not (artalized_dir / required).is_file():
            return ConfigInspection(
                state=ConfigState.CORRUPT,
                details=f"Missing required generated file: {required}",
            )

    try:
        version = (artalized_dir / "VERSION").read_text().strip()
    except OSError as exc:
        return ConfigInspection(
            state=ConfigState.CORRUPT,
            details=f"Could not read VERSION: {exc}",
        )

    if not version:
        return ConfigInspection(
            state=ConfigState.CORRUPT,
            details="VERSION file is empty",
        )

    if version != expected_version:
        return ConfigInspection(
            state=ConfigState.OUTDATED,
            details=f"VERSION {version!r} does not match expected {expected_version!r}",
        )

    return ConfigInspection(state=ConfigState.VALID)
