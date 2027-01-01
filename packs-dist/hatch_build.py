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

"""Vendor the repository's `packs/` tree and root LICENSE file into the built
`artalized-packs` distribution.

The pack source is a sibling of this project rather than a subdirectory of it, because
`packs/` is also the tree an operator points `--artalized-root` at and the tree the
in-repo tooling reads. Rather than move it, the build copies it in. The root LICENSE file is
vendored the same way (AC-002): there is no LICENSE file inside `packs-dist/` itself, and
hatchling's default license-files auto-discovery only looks inside the project's own directory.

Two layouts have to work for each. In a checkout the sources are `../packs` and `../LICENSE`.
In an unpacked sdist they are `./packs` and `./LICENSE`, because the sdist target below writes
them to the sdist root -- without that second case, `uv build` (which builds the wheel from the
sdist it just made) would produce a wheel with no packs and no licence file at all.

Only the packs named in `SHIPPABLE_PACKS` are vendored. Any
directory not on that allowlist stays out of every wheel and sdist.
"""

from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

# Vendored into the wheel under the package directory, so `artalized_packs.pack_source()`
# resolves it with no repository checkout.
_WHEEL_TARGET = "artalized_packs/packs"

# Kept at the sdist root so the checkout layout and the unpacked-sdist layout differ only
# by one directory level, which `_locate_pack_source` below absorbs.
_SDIST_TARGET = "packs"

#: The only pack directories vendored into the distribution. Selection is by explicit
#: allowlist, never by walking `packs/`: a pack directory added later ships nothing until it is named here on purpose. Keep this a plain
#: literal so release checks can read it with `ast.literal_eval` without importing hatchling.
#: The merged `artalized` release distribution (platform-dist/hatch_build.py) reads this same
#: allowlist. git-ops and github-ops are not in this tree: they live in their own repositories
#: and install per workspace as signed release artifacts (REQ-PACK-024).
SHIPPABLE_PACKS = (
    "reference",
    "noop",
    "artalized",
)

# Authoring scaffolds and per-pack test fixtures are checkout-only: nothing resolves them
# at run time, and the pack lister already skips underscore-prefixed directories.
_EXCLUDED_TOP_LEVEL = {"_templates"}
#: Directory names never vendored into the pack distribution. `.venv` joined
#: the set when the per-pack test targets gained their own uv projects: a
#: contributor running the pack suites locally materialises
#: `packs/<pack>/.venv`, which this hook would otherwise walk into and
#: vendor.
_EXCLUDED_DIR_NAMES = {"tests", "__pycache__", ".venv"}

#: Pack-root filenames never vendored into the pack distribution. These are the
#: per-pack test project's own build metadata, created when the pack test
#: suites became their own uv projects so CI could reach them. They sit at the
#: pack root rather than under `tests/`, so the directory-name exclusion above
#: does not catch them, and an installable pack has no use for a resolver
#: lockfile -- the same class of leak the stub-coverage guard exists to prevent.
_EXCLUDED_ROOT_FILENAMES = {"pyproject.toml", "uv.lock"}


class PackSourceBuildHook(BuildHookInterface):
    """Force-include the first-party pack tree and the root LICENSE into wheel and sdist alike."""

    PLUGIN_NAME = "pack-source"

    def initialize(self, version, build_data):
        """Map every shippable pack file, plus the root LICENSE, into the archive being built."""
        source = _locate_pack_source(Path(self.root))
        prefix = _SDIST_TARGET if self.target_name == "sdist" else _WHEEL_TARGET
        for path in _shippable_files(source):
            relative = path.relative_to(source)
            build_data["force_include"][str(path)] = f"{prefix}/{relative}"
        license_source = _locate_license_source(Path(self.root))
        build_data["force_include"][str(license_source)] = "LICENSE"


def _locate_pack_source(project_root: Path) -> Path:
    """Return the pack tree for either the checkout or the unpacked-sdist layout."""
    for candidate in (project_root.parent / "packs", project_root / "packs"):
        if candidate.is_dir():
            return candidate
    raise RuntimeError(
        f"no pack source found next to {project_root}; expected ../packs (checkout) "
        "or ./packs (unpacked sdist)"
    )


def _locate_license_source(project_root: Path) -> Path:
    """Return the LICENSE file for either the checkout or the unpacked-sdist layout."""
    for candidate in (project_root.parent / "LICENSE", project_root / "LICENSE"):
        if candidate.is_file():
            return candidate
    raise RuntimeError(
        f"no LICENSE file found next to {project_root}; expected ../LICENSE (checkout) "
        "or ./LICENSE (unpacked sdist)"
    )


def _shippable_files(source: Path) -> list[Path]:
    """Return every pack file that belongs in a distribution, sorted for reproducibility."""
    shippable: list[Path] = []
    for pack in sorted(source.iterdir()):
        if not pack.is_dir() or pack.name in _EXCLUDED_TOP_LEVEL or pack.name.startswith("_"):
            continue
        if pack.name not in SHIPPABLE_PACKS:
            continue
        for path in sorted(pack.rglob("*")):
            if path.is_file() and not _is_excluded(path.relative_to(pack)):
                shippable.append(path)
    if not shippable:
        raise RuntimeError(f"pack source {source} yielded no shippable files")
    return shippable


def _is_excluded(relative: Path) -> bool:
    """Whether a pack-relative path is excluded from the distribution."""
    if any(part in _EXCLUDED_DIR_NAMES for part in relative.parts):
        return True
    # Only at the pack ROOT: a pack that legitimately ships a nested
    # `pyproject.toml` as pack content keeps it.
    return len(relative.parts) == 1 and relative.name in _EXCLUDED_ROOT_FILENAMES
