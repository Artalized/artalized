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

"""Resolve the Artalized root (the directory holding `packs/`) or refuse.

The process working directory is never an implicit root: a service started
with `WorkingDirectory=%h` would deterministically adopt a directory with no
`packs/`, surfacing the failure much later as an unrelated project-load error.
An unresolvable pack source is a startup failure instead (Fail Fast at Startup).
"""

import os
from pathlib import Path

from .pack_resolution import PACK_SOURCE_DIRNAME, PACK_SOURCE_ENV_VAR, platform_pack_source

__all__ = ["ArtalizedRootError", "resolve_artalized_root"]

_OVERRIDE_HINT = (
    f"Pass --artalized-root <checkout> (a directory containing {PACK_SOURCE_DIRNAME}/) "
    f"or set {PACK_SOURCE_ENV_VAR}=<checkout>/{PACK_SOURCE_DIRNAME}. "
    "From a checkout, `scripts/start-server.sh` and `demo/launch.sh` do this for you."
)


class ArtalizedRootError(Exception):
    """The server cannot determine where its pack source lives."""


def _is_readable_dir(path: Path) -> bool:
    return path.is_dir() and os.access(path, os.R_OK | os.X_OK)


def resolve_artalized_root(explicit_root: Path | None = None) -> Path:
    """Return the Artalized root, raising ArtalizedRootError when none resolves."""
    if explicit_root is not None:
        pack_dir = explicit_root / PACK_SOURCE_DIRNAME
        if not _is_readable_dir(pack_dir):
            raise ArtalizedRootError(
                f"--artalized-root {explicit_root} has no readable "
                f"{PACK_SOURCE_DIRNAME}/ directory ({pack_dir}). {_OVERRIDE_HINT}"
            )
        return explicit_root

    override = os.environ.get(PACK_SOURCE_ENV_VAR, "").strip()
    if override:
        if not _is_readable_dir(Path(override)):
            raise ArtalizedRootError(
                f"{PACK_SOURCE_ENV_VAR}={override} is not a readable directory. {_OVERRIDE_HINT}"
            )
        return Path(override).parent

    shipped = platform_pack_source()
    if shipped is None or not _is_readable_dir(shipped):
        module_origin = Path(__file__).resolve().parent
        raise ArtalizedRootError(
            "Cannot resolve the pack source. Searched: "
            f"(1) {PACK_SOURCE_ENV_VAR} (unset); "
            "(2) the vendored pack source of the installed artalized-packs "
            "distribution (none found); "
            f"(3) a {PACK_SOURCE_DIRNAME}/ directory at or above {module_origin} "
            f"(none found). The working directory is not searched. {_OVERRIDE_HINT}"
        )
    return shipped.parent
