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

"""Vendor the server, engine, CLI and allowlisted packs into the one `artalized` distribution.

The release builds a single distribution (REQ-PLATFORM-071), but the source stays split into
the component projects the repository develops and tests independently. This hook maps each
component package into the archive at its import path, so the wheel installs `artalized_server`,
`artalized_pipeline`, `artalized_cli` and `artalized_packs` side by side in one environment.

Nothing is decided twice. The pack allowlist is SHIPPABLE_PACKS in packs-dist/hatch_build.py
and the build commit comes from cli/hatch_build.py: in a checkout both hooks are loaded by path
and their own helpers do the work.

Two layouts have to work, as for the component hooks. In a checkout the sources are the sibling
component directories (`../server/artalized_server`, `../packs`, ...). In an unpacked sdist they
are already vendored at the archive root (`./artalized_server`, `./artalized_packs/packs`, ...),
because the sdist carries exactly the tree the wheel will -- `uv build` builds the wheel from the
sdist it just made, so without the second case the wheel would be empty.
"""

import importlib.util
import shutil
import tempfile
from pathlib import Path
from types import ModuleType

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

#: (component directory, package) pairs vendored verbatim from a checkout.
_COMPONENT_PACKAGES = (
    ("server", "artalized_server"),
    ("pipeline", "artalized_pipeline"),
    ("cli", "artalized_cli"),
)
_PACKS_PACKAGE = "artalized_packs"
_VENDORED_PACKS = f"{_PACKS_PACKAGE}/packs"
_BUILD_INFO = "artalized_cli/_build_info.py"
_EXCLUDED_DIR_NAMES = {"__pycache__"}
_EXCLUDED_SUFFIXES = {".pyc", ".pyo"}


class PlatformBuildHook(BuildHookInterface):
    """Force-include the component packages, the allowlisted packs and LICENSE."""

    PLUGIN_NAME = "platform-source"

    def initialize(self, version, build_data):
        """Map every vendored file to its archive path; identical for wheel and sdist."""
        project_root = Path(self.root)
        if _is_checkout(project_root):
            mapping, self._scratch_dir = _checkout_mapping(project_root.parent)
        else:
            mapping, self._scratch_dir = _sdist_mapping(project_root), None
        for source, target in mapping.items():
            build_data["force_include"][str(source)] = target

    def finalize(self, version, build_data, artifact_path):
        """Remove the temporary directory the generated build info was written into."""
        if getattr(self, "_scratch_dir", None) is not None:
            shutil.rmtree(self._scratch_dir, ignore_errors=True)


def _is_checkout(project_root: Path) -> bool:
    return (project_root.parent / "server" / "artalized_server").is_dir()


def _checkout_mapping(repo_root: Path) -> tuple[dict[Path, str], Path]:
    """Map sources from a repository checkout; returns the mapping and a scratch directory."""
    packs_hook = _load_sibling_hook(
        repo_root / "packs-dist" / "hatch_build.py", "artalized_packs_hook"
    )
    cli_hook = _load_sibling_hook(repo_root / "cli" / "hatch_build.py", "artalized_cli_hook")
    mapping: dict[Path, str] = {}
    for component, package in _COMPONENT_PACKAGES:
        mapping.update(_package_files(repo_root / component / package, package))
    mapping.update(_package_files(repo_root / "packs-dist" / _PACKS_PACKAGE, _PACKS_PACKAGE))
    pack_source = packs_hook._locate_pack_source(repo_root / "packs-dist")
    for path in packs_hook._shippable_files(pack_source):
        mapping[path] = f"{_VENDORED_PACKS}/{path.relative_to(pack_source).as_posix()}"
    mapping[packs_hook._locate_license_source(repo_root / "packs-dist")] = "LICENSE"
    scratch_dir = Path(tempfile.mkdtemp(prefix="artalized-platform-build-info-"))
    build_info = scratch_dir / "_build_info.py"
    build_info.write_text(
        cli_hook.render_build_info(cli_hook.resolve_build_commit(repo_root / "cli")),
        encoding="utf-8",
    )
    mapping[build_info] = _BUILD_INFO
    return mapping, scratch_dir


def _sdist_mapping(project_root: Path) -> dict[Path, str]:
    """Map the tree an unpacked sdist already carries, unchanged."""
    packages = [package for _component, package in _COMPONENT_PACKAGES] + [_PACKS_PACKAGE]
    missing = [package for package in packages if not (project_root / package).is_dir()]
    if missing or not (project_root / "LICENSE").is_file():
        raise RuntimeError(
            f"{project_root} is neither a checkout (no ../server/artalized_server) nor an unpacked "
            f"artalized sdist (missing: {', '.join(missing) or 'LICENSE'})"
        )
    mapping: dict[Path, str] = {project_root / "LICENSE": "LICENSE"}
    for package in packages:
        mapping.update(_package_files(project_root / package, package))
    return mapping


def _package_files(source: Path, target_prefix: str) -> dict[Path, str]:
    """Every file under `source` mapped below `target_prefix`, minus bytecode caches."""
    if not source.is_dir():
        raise RuntimeError(f"no package source at {source}")
    return {
        path: f"{target_prefix}/{path.relative_to(source).as_posix()}"
        for path in sorted(source.rglob("*"))
        if path.is_file() and not _is_excluded(path.relative_to(source))
    }


def _is_excluded(relative: Path) -> bool:
    return relative.suffix in _EXCLUDED_SUFFIXES or any(
        part in _EXCLUDED_DIR_NAMES for part in relative.parts
    )


def _load_sibling_hook(path: Path, module_name: str) -> ModuleType:
    """Load a component's build hook by path, so its helpers are reused rather than copied."""
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load the build hook at {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
