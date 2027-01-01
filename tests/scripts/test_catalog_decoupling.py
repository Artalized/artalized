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

"""AC-004 regression gate: installing a pack never consults the marketplace catalog.

A functional test proving "install works while no catalog process is running"
would be true in every CI run regardless of coupling, since nothing here ever
starts one -- it would not actually catch a future change that wires the two
together. The structural check below is what would: it asserts that no source
file outside `catalog/` itself references the catalog package or its console
script at all, so a future PR that makes an install path *call* the catalog
fails this test immediately, rather than only failing once such a call
happened to run against an unreachable catalog in some environment.
"""

import re
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]

# Directories that make up the install path (and everything it can reach); the
# client lives in its own repository. `catalog/` itself obviously names its own package, and
# `doc/`/`requirements/` reference it in prose describing the decoupling --
# both are expected and excluded.
_INSTALL_PATH_DIRS = ("pipeline", "server", "cli")

_FORBIDDEN_PATTERN = re.compile(r"artalized[_-]catalog")

# File extensions worth scanning: source and config, not binary or lock files.
_SCANNED_SUFFIXES = frozenset({".py", ".dart", ".yaml", ".yml", ".json", ".toml"})


def _source_files(directory: Path):
    for path in directory.rglob("*"):
        if not path.is_file():
            continue
        if path.suffix not in _SCANNED_SUFFIXES:
            continue
        if any(part in {".venv", "build", ".dart_tool", "node_modules"} for part in path.parts):
            continue
        yield path


def test_install_path_never_references_the_catalog():
    offending: list[str] = []
    for dirname in _INSTALL_PATH_DIRS:
        directory = _REPO_ROOT / dirname
        if not directory.is_dir():
            continue
        for path in _source_files(directory):
            text = path.read_text(errors="ignore")
            if _FORBIDDEN_PATTERN.search(text):
                offending.append(str(path.relative_to(_REPO_ROOT)))

    assert offending == [], (
        "the install path (pipeline/, server/, cli/) must never reference "
        f"the marketplace catalog (AC-004), but found a reference in: {offending}"
    )


def test_catalog_component_is_never_a_declared_dependency_of_the_install_path():
    """Belt-and-suspenders: even an indirect dependency declaration would be
    a coupling regression, so check pyproject.toml dependency lists
    specifically, not just free-text source."""
    manifest_names = ("pyproject.toml",)
    offending: list[str] = []
    for dirname in _INSTALL_PATH_DIRS:
        directory = _REPO_ROOT / dirname
        if not directory.is_dir():
            continue
        for manifest_name in manifest_names:
            manifest_path = directory / manifest_name
            if manifest_path.is_file() and _FORBIDDEN_PATTERN.search(manifest_path.read_text()):
                offending.append(str(manifest_path.relative_to(_REPO_ROOT)))

    assert offending == [], f"install-path manifests must never depend on the catalog: {offending}"
