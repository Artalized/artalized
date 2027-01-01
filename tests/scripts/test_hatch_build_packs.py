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

"""Tests for the SHIPPABLE_PACKS allowlist in packs-dist/hatch_build.py.

The build hook imports `hatchling`, which test environments lack, so the module is loaded
by path with a stubbed `hatchling.builders.hooks.plugin.interface`. Nothing here needs
network access except the real-build test, which needs `uv` and hatchling resolvable.
"""

import ast
import importlib.util
import shutil
import subprocess
import sys
import tarfile
import types
import zipfile
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_HOOK_PATH = _REPO_ROOT / "packs-dist" / "hatch_build.py"

_EXPECTED_ALLOWLIST = {"reference", "noop", "artalized"}
_ACME_NAMES = ("acme",)


def _load_hook_module():
    """Load hatch_build.py by path with hatchling stubbed out."""
    stubs = {}
    for dotted in (
        "hatchling",
        "hatchling.builders",
        "hatchling.builders.hooks",
        "hatchling.builders.hooks.plugin",
        "hatchling.builders.hooks.plugin.interface",
    ):
        stubs[dotted] = types.ModuleType(dotted)
    stubs["hatchling.builders.hooks.plugin.interface"].BuildHookInterface = object
    previous = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        spec = importlib.util.spec_from_file_location("hatch_build_under_test", _HOOK_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        for name, original in previous.items():
            if original is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original
    return module


def _make_pack_tree(packs_root: Path, names) -> None:
    """Create one pack directory per name, each holding a manifest and a nested file."""
    for name in names:
        pack = packs_root / name
        (pack / "pipelines").mkdir(parents=True)
        (pack / "pack.yaml").write_text(f"name: {name}\n")
        (pack / "pipelines" / "main.yaml").write_text("nodes: []\n")


def _shipped_pack_names(module, packs_root: Path) -> set[str]:
    return {path.relative_to(packs_root).parts[0] for path in module._shippable_files(packs_root)}


def test_shippable_packs_is_the_expected_literal_allowlist():
    source = _HOOK_PATH.read_text()
    allowlist = None
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and any(
            getattr(target, "id", "") == "SHIPPABLE_PACKS" for target in node.targets
        ):
            allowlist = ast.literal_eval(node.value)
    assert allowlist is not None, "hatch_build.py must define a literal SHIPPABLE_PACKS"
    assert set(allowlist) == _EXPECTED_ALLOWLIST
    assert len(allowlist) == len(_EXPECTED_ALLOWLIST)


def test_acme_packs_ship_nothing(tmp_path):
    module = _load_hook_module()
    packs_root = tmp_path / "packs"
    _make_pack_tree(packs_root, [*_EXPECTED_ALLOWLIST, *_ACME_NAMES])

    shipped = _shipped_pack_names(module, packs_root)

    assert shipped == _EXPECTED_ALLOWLIST


def test_unlisted_pack_ships_nothing_until_listed(tmp_path):
    module = _load_hook_module()
    packs_root = tmp_path / "packs"
    _make_pack_tree(packs_root, [*_EXPECTED_ALLOWLIST, "brand-new-pack"])

    assert "brand-new-pack" not in _shipped_pack_names(module, packs_root)

    module.SHIPPABLE_PACKS = (*module.SHIPPABLE_PACKS, "brand-new-pack")

    assert "brand-new-pack" in _shipped_pack_names(module, packs_root)


def test_template_and_underscore_directories_still_skipped(tmp_path):
    module = _load_hook_module()
    packs_root = tmp_path / "packs"
    _make_pack_tree(packs_root, [*_EXPECTED_ALLOWLIST, "_templates", "_private"])

    assert _shipped_pack_names(module, packs_root) == _EXPECTED_ALLOWLIST


def test_empty_result_still_raises(tmp_path):
    module = _load_hook_module()
    packs_root = tmp_path / "packs"
    _make_pack_tree(packs_root, _ACME_NAMES)

    with pytest.raises(RuntimeError, match="no shippable files"):
        module._shippable_files(packs_root)


@pytest.mark.skipif(shutil.which("uv") is None, reason="uv is not installed")
def test_real_build_archives_contain_no_acme_pack(tmp_path):
    checkout = tmp_path / "checkout"
    shutil.copytree(
        _REPO_ROOT / "packs-dist",
        checkout / "packs-dist",
        ignore=shutil.ignore_patterns(".venv", "dist", "__pycache__"),
    )
    shutil.copy(_REPO_ROOT / "LICENSE", checkout / "LICENSE")
    _make_pack_tree(checkout / "packs", [*_EXPECTED_ALLOWLIST, *_ACME_NAMES])
    output_dir = tmp_path / "out"

    build = subprocess.run(
        ["uv", "build", "--out-dir", str(output_dir)],
        cwd=checkout / "packs-dist",
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert build.returncode == 0, build.stderr

    wheel = next(output_dir.glob("*.whl"))
    sdist = next(output_dir.glob("*.tar.gz"))
    with zipfile.ZipFile(wheel) as archive:
        wheel_members = archive.namelist()
    with tarfile.open(sdist) as archive:
        sdist_members = archive.getnames()
    members = wheel_members + sdist_members

    assert any("packs/reference/" in member for member in members)
    assert [member for member in members if "acme" in member] == []
