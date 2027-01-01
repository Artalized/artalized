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


"""Tests for the merged `artalized` release distribution built by platform-dist/.

The release builds one distribution holding the server, the pipeline engine, the CLI and the
allowlisted packs (REQ-PLATFORM-071). Its pyproject must cover what the component pyprojects
declare -- every third-party dependency and every console script -- and the real build must
carry the three packages plus only the packs on SHIPPABLE_PACKS. The real-build test needs `uv`
and hatchling resolvable.
"""

import ast
import os
import re
import shutil
import subprocess
import tarfile
import tomllib
import zipfile
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PLATFORM_DIST = _REPO_ROOT / "platform-dist"
_COMPONENT_DIRS = ("server", "pipeline", "cli")
_PYTHON_PACKAGES = ("artalized_server", "artalized_pipeline", "artalized_cli", "artalized_packs")
_PACKS_HOOK = _REPO_ROOT / "packs-dist" / "hatch_build.py"
_REQUIREMENT_NAME_RE = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)")


def _project(directory: Path) -> dict:
    return tomllib.loads((directory / "pyproject.toml").read_text(encoding="utf-8"))["project"]


def _requirement_name(requirement: str) -> str:
    return _REQUIREMENT_NAME_RE.match(requirement).group(1).lower().replace("_", "-")


def _shippable_packs() -> set[str]:
    for node in ast.parse(_PACKS_HOOK.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign) and any(
            getattr(t, "id", "") == "SHIPPABLE_PACKS" for t in node.targets
        ):
            return set(ast.literal_eval(node.value))
    raise AssertionError("packs-dist/hatch_build.py declares no SHIPPABLE_PACKS")


def test_the_distribution_is_named_artalized():
    assert _project(_PLATFORM_DIST)["name"] == "artalized"


def test_the_package_page_works_outside_the_repository():
    page = (_PLATFORM_DIST / _project(_PLATFORM_DIST)["readme"]).read_text(encoding="utf-8")
    targets = re.findall(r"\]\(([^)]+)\)", page)

    assert targets
    assert [target for target in targets if not target.startswith("https://")] == []


def test_the_package_page_and_the_readme_install_the_same_way():
    command = "uv tool install artalized\n"

    assert command in (_PLATFORM_DIST / "README.md").read_text(encoding="utf-8")
    assert command in (_REPO_ROOT / "README.md").read_text(encoding="utf-8")


def test_requires_python_is_the_strictest_component_floor():
    assert _project(_PLATFORM_DIST)["requires-python"] == ">=3.12.7"
    assert _project(_REPO_ROOT / "cli")["requires-python"] == ">=3.12.7"


def test_declares_every_component_console_script():
    expected: dict[str, str] = {}
    for component in _COMPONENT_DIRS:
        expected.update(_project(_REPO_ROOT / component)["scripts"])
    assert _project(_PLATFORM_DIST)["scripts"] == expected


def test_declares_every_third_party_dependency_and_no_component_distribution():
    declared = {
        _requirement_name(requirement) for requirement in _project(_PLATFORM_DIST)["dependencies"]
    }
    required = {
        _requirement_name(requirement)
        for component in _COMPONENT_DIRS
        for requirement in _project(_REPO_ROOT / component)["dependencies"]
        if not _requirement_name(requirement).startswith("artalized")
    }
    assert required <= declared, f"missing: {sorted(required - declared)}"
    assert [name for name in declared if name.startswith("artalized")] == []
    assert declared <= required, f"declared but no component needs: {sorted(declared - required)}"


def test_the_version_moves_in_lockstep_with_the_components():
    assert _project(_PLATFORM_DIST)["version"] == _project(_REPO_ROOT / "server")["version"]


def _copy_build_inputs(destination: Path) -> None:
    """Copy exactly what the platform build reads from a checkout into `destination`."""
    ignore = shutil.ignore_patterns(".venv", "dist", "__pycache__", "tests", "uv.lock")
    shutil.copytree(_PLATFORM_DIST, destination / "platform-dist", ignore=ignore)
    shutil.copytree(_REPO_ROOT / "packs-dist", destination / "packs-dist", ignore=ignore)
    shutil.copytree(_REPO_ROOT / "packs", destination / "packs", ignore=ignore)
    for component, package in zip(_COMPONENT_DIRS, _PYTHON_PACKAGES):
        shutil.copytree(
            _REPO_ROOT / component / package, destination / component / package, ignore=ignore
        )
    shutil.copy(_REPO_ROOT / "cli" / "hatch_build.py", destination / "cli" / "hatch_build.py")
    shutil.copy(_REPO_ROOT / "LICENSE", destination / "LICENSE")


def _shipped_pack_names(members: list[str], prefix: str) -> set[str]:
    marker = f"{prefix}artalized_packs/packs/"
    return {
        member[len(marker) :].split("/", 1)[0]
        for member in members
        if member.startswith(marker) and member != marker
    }


@pytest.fixture(scope="module")
def built_distribution(tmp_path_factory) -> tuple[list[str], list[str], str, Path]:
    checkout = tmp_path_factory.mktemp("checkout")
    _copy_build_inputs(checkout)
    output_dir = checkout / "out"
    build = subprocess.run(
        ["uv", "build", "--out-dir", str(output_dir)],
        cwd=checkout / "platform-dist",
        capture_output=True,
        text=True,
        timeout=600,
        env={**os.environ, "ARTALIZED_BUILD_COMMIT": "feedc0ffee12"},
    )
    assert build.returncode == 0, build.stderr
    artifacts = sorted(
        path.name for path in output_dir.iterdir() if path.name.endswith((".whl", ".tar.gz"))
    )
    version = _project(_PLATFORM_DIST)["version"]
    assert artifacts == [f"artalized-{version}-py3-none-any.whl", f"artalized-{version}.tar.gz"]
    with zipfile.ZipFile(output_dir / artifacts[0]) as archive:
        wheel_members = archive.namelist()
        build_info = archive.read("artalized_cli/_build_info.py").decode()
        entry_points = archive.read(f"artalized-{version}.dist-info/entry_points.txt").decode()
        metadata = archive.read(f"artalized-{version}.dist-info/METADATA").decode()
    with tarfile.open(output_dir / artifacts[1]) as archive:
        sdist_members = archive.getnames()
    return wheel_members, sdist_members, build_info + entry_points + metadata, output_dir


@pytest.mark.skipif(shutil.which("uv") is None, reason="uv is not installed")
def test_wheel_holds_the_three_packages_and_only_the_allowlisted_packs(built_distribution):
    wheel_members, _sdist, _text, _dir = built_distribution
    for package in _PYTHON_PACKAGES:
        assert f"{package}/__init__.py" in wheel_members
    assert (
        _shipped_pack_names(wheel_members, "")
        == _shippable_packs()
        == {"reference", "noop", "artalized"}
    )
    assert [member for member in wheel_members if "acme" in member] == []
    assert [
        member for member in wheel_members if "__pycache__" in member or member.endswith(".pyc")
    ] == []
    assert "LICENSE" in wheel_members


@pytest.mark.skipif(shutil.which("uv") is None, reason="uv is not installed")
def test_sdist_holds_the_same_tree(built_distribution):
    _wheel, sdist_members, _text, _dir = built_distribution
    version = _project(_PLATFORM_DIST)["version"]
    prefix = f"artalized-{version}/"
    for package in _PYTHON_PACKAGES:
        assert f"{prefix}{package}/__init__.py" in sdist_members
    assert f"{prefix}LICENSE" in sdist_members
    assert _shipped_pack_names(sdist_members, prefix) == _shippable_packs()
    assert [member for member in sdist_members if "acme" in member] == []


@pytest.mark.skipif(shutil.which("uv") is None, reason="uv is not installed")
def test_wheel_metadata_names_the_scripts_python_floor_and_build_commit(built_distribution):
    _wheel, _sdist, text, _dir = built_distribution
    for script in (
        "artalized",
        "ai",
        "artalized-server",
        "artalized-engine",
        "artalized-mcp-server",
    ):
        assert re.search(rf"^{re.escape(script)} = ", text, re.MULTILINE), script
    assert "Requires-Python: >=3.12.7" in text
    assert 'BUILD_COMMIT = "feedc0ffee12"' in text
    assert "Requires-Dist: artalized" not in text
