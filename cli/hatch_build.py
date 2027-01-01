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

"""Vendor the repository's root LICENSE file and the build commit into the built distribution.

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

Build commit (REQ-PLATFORM-056 AC-005): the same hook also writes `artalized_cli/_build_info.py`
holding the short commit the build came from, so an installed build with no repository checkout
still reports it in `artalized --version`. The value comes from, in order: the
`ARTALIZED_BUILD_COMMIT` environment variable (CI sets it), the file an unpacked sdist already
carries (a wheel built from an sdist has no git metadata, and must not pick up a different
repository's commit if it happens to be unpacked inside one), `git rev-parse --short HEAD`, and
finally the explicit marker `unknown` -- never an empty string. The file is generated into a
temporary directory and force-included, so the source tree never holds it.
"""

import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

UNKNOWN_COMMIT = "unknown"
_BUILD_INFO_RELATIVE_PATH = Path("artalized_cli") / "_build_info.py"
_BUILD_COMMIT_LINE_RE = re.compile(r'^BUILD_COMMIT\s*=\s*"([^"]*)"', re.MULTILINE)


class LicenseSourceBuildHook(BuildHookInterface):
    """Force-include the repository-root LICENSE file and the build commit into the archive."""

    PLUGIN_NAME = "license-source"

    def initialize(self, version, build_data):
        """Map the resolved root LICENSE file, and the generated build info, into the archive."""
        project_root = Path(self.root)
        source = _locate_license_source(project_root)
        build_data["force_include"][str(source)] = "LICENSE"

        # A wheel built from an unpacked sdist already carries the generated file as part of
        # the package; including it a second time would collide.
        if not (project_root / _BUILD_INFO_RELATIVE_PATH).is_file():
            self._scratch_dir = Path(tempfile.mkdtemp(prefix="artalized-cli-build-info-"))
            generated = self._scratch_dir / "_build_info.py"
            generated.write_text(
                render_build_info(resolve_build_commit(project_root)), encoding="utf-8"
            )
            build_data["force_include"][str(generated)] = str(_BUILD_INFO_RELATIVE_PATH)

    def finalize(self, version, build_data, artifact_path):
        """Remove the temporary directory the generated build info was written into."""
        scratch_dir = getattr(self, "_scratch_dir", None)
        if scratch_dir is not None:
            shutil.rmtree(scratch_dir, ignore_errors=True)


def render_build_info(commit: str) -> str:
    """The text of the generated module: one constant, never empty."""
    return f'# Generated at build time by cli/hatch_build.py -- do not edit.\nBUILD_COMMIT = "{commit or UNKNOWN_COMMIT}"\n'


def resolve_build_commit(project_root: Path) -> str:
    """Return the short commit this build came from, or `unknown`."""
    from_environment = os.environ.get("ARTALIZED_BUILD_COMMIT", "").strip()
    if from_environment:
        return from_environment[:12]
    carried = _commit_carried_by_sdist(project_root)
    if carried:
        return carried
    return _commit_from_git(project_root) or UNKNOWN_COMMIT


def _commit_carried_by_sdist(project_root: Path) -> str | None:
    build_info = project_root / _BUILD_INFO_RELATIVE_PATH
    if not build_info.is_file():
        return None
    match = _BUILD_COMMIT_LINE_RE.search(build_info.read_text(encoding="utf-8"))
    return match.group(1).strip() or None if match else None


def _commit_from_git(project_root: Path) -> str | None:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(project_root),
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    commit = result.stdout.strip()
    return commit if result.returncode == 0 and commit else None


def _locate_license_source(project_root: Path) -> Path:
    """Return the LICENSE file for either the checkout or the unpacked-sdist layout."""
    for candidate in (project_root.parent / "LICENSE", project_root / "LICENSE"):
        if candidate.is_file():
            return candidate
    raise RuntimeError(
        f"no LICENSE file found next to {project_root}; expected ../LICENSE (checkout) "
        "or ./LICENSE (unpacked sdist)"
    )
