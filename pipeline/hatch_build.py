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

"""Vendor the repository's root LICENSE file into the built distribution.

AC-002 requires that the built wheel and sdist for this component each carry the licence file
content, not just the `license = "Apache-2.0"` metadata line. There is no LICENSE file inside
this component's own directory -- only the repository-root one -- and hatchling's default
license-files auto-discovery only looks inside the project's own directory, so this
force-includes it explicitly, following the same dual-layout pattern
`packs-dist/hatch_build.py` already established for vendoring `packs/`.

Two layouts have to work. In a checkout the source is `../LICENSE`. In an unpacked sdist it is
`./LICENSE`, because the sdist target below writes it to the sdist root -- without that second
case, `uv build` (which builds the wheel from the sdist it just made) would produce a wheel with
no licence file at all.
"""

from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


class LicenseSourceBuildHook(BuildHookInterface):
    """Force-include the repository-root LICENSE file into wheel and sdist alike."""

    PLUGIN_NAME = "license-source"

    def initialize(self, version, build_data):
        """Map the resolved root LICENSE file into the archive being built."""
        source = _locate_license_source(Path(self.root))
        build_data["force_include"][str(source)] = "LICENSE"


def _locate_license_source(project_root: Path) -> Path:
    """Return the LICENSE file for either the checkout or the unpacked-sdist layout."""
    for candidate in (project_root.parent / "LICENSE", project_root / "LICENSE"):
        if candidate.is_file():
            return candidate
    raise RuntimeError(
        f"no LICENSE file found next to {project_root}; expected ../LICENSE (checkout) "
        "or ./LICENSE (unpacked sdist)"
    )
