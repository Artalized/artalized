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

"""REQ-PIPELINE-148: helper discovery and the shadow pack tree cover imported pack modules."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from artalized_pipeline import patched_assets
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.patched_assets import (
    PatchedCopyRefused,
    build_shadow_pack_root,
    find_patched_copy,
    installed_helper_files,
    installed_import_scan,
    node_patched_copy_overlay,
    overlay_pack_root,
    overlay_script_path,
    patched_copy_directory,
    patched_pack_root_directory,
)
from artalized_pipeline.watchdog_repair import (
    FailedNodeEvidence,
    build_repair_inputs,
)

NODE_SCRIPT = """\
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from node_support import run
print(run())
"""
NODE_SUPPORT = """\
import sys
from pathlib import Path
import json
sys.path.append(str(Path(__file__).resolve().parents[1] / "projection" / "scripts"))
import deep_module
import sibling_module
import cycle_a

def run():
    return deep_module.value() + "+" + sibling_module.value()
"""
DEEP_BROKEN = "def value():\n    raise RuntimeError('deep-broken')\n"
DEEP_FIXED = "def value():\n    return 'deep-repaired'\n"


def _write(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


def _install_pack(workspace: Path) -> Path:
    pack_root = workspace / ".artalized" / "packs" / "testpack"
    _write(pack_root / "manifest.json", json.dumps({"name": "testpack"}))
    _write(pack_root / "scripts" / "node.py", NODE_SCRIPT)
    _write(pack_root / "scripts" / "node_support.py", NODE_SUPPORT)
    _write(pack_root / "scripts" / "sibling_module.py", "def value():\n    return 'sibling-ok'\n")
    _write(pack_root / "scripts" / "cycle_a.py", "import cycle_b\n")
    _write(pack_root / "scripts" / "cycle_b.py", "import cycle_a\n")
    _write(pack_root / "projection" / "scripts" / "deep_module.py", DEEP_BROKEN)
    return pack_root


def _node() -> PipelineNode:
    return PipelineNode(id="node", type=NodeType.SCRIPT, script="testpack:scripts/node.py")


class TestScan:
    def test_a_literal_python_helper_that_is_also_imported_is_a_module_but_the_script_is_not(
        self, tmp_path
    ):
        pack_root = _install_pack(tmp_path)
        _write(
            pack_root / "scripts" / "node.py",
            "import sys\nfrom pathlib import Path\n"
            "sys.path.insert(0, str(Path(__file__).resolve().parent))\n"
            "import sibling_module\n"
            '_HELPER = "$ARTALIZED_PACK_ROOT/scripts/sibling_module.py"\n',
        )

        scan = installed_import_scan(tmp_path, _node())

        assert "scripts/sibling_module.py" in scan.modules
        assert "scripts/node.py" not in scan.modules

    def test_both_chain_modules_are_listed_with_their_pack_path_and_a_cycle_terminates(
        self, tmp_path
    ):
        pack_root = _install_pack(tmp_path)

        helpers = installed_helper_files(tmp_path, _node())

        assert helpers == {
            "projection/scripts/deep_module.py": pack_root / "projection/scripts/deep_module.py",
            "scripts/cycle_a.py": pack_root / "scripts/cycle_a.py",
            "scripts/cycle_b.py": pack_root / "scripts/cycle_b.py",
            "scripts/node_support.py": pack_root / "scripts/node_support.py",
            "scripts/sibling_module.py": pack_root / "scripts/sibling_module.py",
        }

    def test_standard_library_third_party_and_out_of_pack_modules_are_not_listed(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        outside = tmp_path / "outside"
        _write(outside / "outside_module.py", "VALUE = 1\n")
        _write(
            pack_root / "scripts" / "node.py",
            "import os, json, pytest\n"
            "import sys\n"
            f"sys.path.append({str(outside)!r})\n"
            "import outside_module\n",
        )

        assert installed_helper_files(tmp_path, _node()) == {}

    def test_a_dynamic_import_is_not_followed_and_the_evidence_names_it(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        _write(
            pack_root / "scripts" / "node.py",
            "import importlib\nname = 'deep_module'\nimportlib.import_module(name)\n"
            "importlib.import_module('sibling_module')\n",
        )
        evidence = FailedNodeEvidence(
            pipeline_id="p",
            node=_node(),
            run_id="run-1",
            run_key="run-1",
            variable_scope=None,
            failed_node_run_id=None,
            failure_reason="boom",
            failure_evidence="",
            resolved_inputs={},
            stdin=None,
            output=None,
            output_detail=None,
            node_pack="testpack",
        )

        inputs = build_repair_inputs(
            tmp_path, None, evidence, attempt_number=1, max_attempts=1, previous_attempt_note=None
        )
        document = json.loads(Path(inputs["evidence_file"]).read_text())

        assert [row["pack_path"] for row in document["helper_files"]] == [
            "scripts/sibling_module.py"
        ]
        assert document["helper_imports_not_followed"] == [
            {"pack_path": "scripts/node.py", "line": 3}
        ]

    def test_failure_evidence_scans_the_imports_once(self, tmp_path, monkeypatch):
        pack_root = _install_pack(tmp_path)
        _write(pack_root / "scripts" / "node.py", "import sibling_module\n")
        _write(pack_root / "scripts" / "sibling_module.py", "x = 1\n")
        calls: list[int] = []
        real_scan = patched_assets.scan_imported_modules

        def counting_scan(*args, **kwargs):
            calls.append(1)
            return real_scan(*args, **kwargs)

        monkeypatch.setattr(patched_assets, "scan_imported_modules", counting_scan)
        evidence = FailedNodeEvidence(
            pipeline_id="p",
            node=_node(),
            run_id="run-1",
            run_key="run-1",
            variable_scope=None,
            failed_node_run_id=None,
            failure_reason="boom",
            failure_evidence="",
            resolved_inputs={},
            stdin=None,
            output=None,
            output_detail=None,
            node_pack="testpack",
        )

        build_repair_inputs(
            tmp_path, None, evidence, attempt_number=1, max_attempts=1, previous_attempt_note=None
        )

        assert len(calls) == 1

    def test_a_script_without_imports_has_unchanged_evidence(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        _write(pack_root / "scripts" / "node.py", "print('plain')\n")

        assert installed_helper_files(tmp_path, _node()) == {}


class TestAllowList:
    def _patched(self, tmp_path: Path, name: str, body: str = "x = 1\n") -> None:
        _write(patched_copy_directory(tmp_path, "run-1", "node") / name, body)

    def test_an_imported_module_outside_scripts_is_accepted(self, tmp_path):
        _install_pack(tmp_path)
        self._patched(tmp_path, "deep_module.py", DEEP_FIXED)

        copy = find_patched_copy(tmp_path, "run-1", _node())

        assert copy is not None
        assert copy.helper_pack_paths == (("deep_module.py", "projection/scripts/deep_module.py"),)

    def test_a_file_the_evidence_does_not_list_is_refused(self, tmp_path):
        _install_pack(tmp_path)
        self._patched(tmp_path, "unlisted.py")

        with pytest.raises(PatchedCopyRefused):
            find_patched_copy(tmp_path, "run-1", _node())

    def test_a_module_linked_out_of_the_pack_is_not_a_helper_and_is_refused(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        elsewhere = _write(tmp_path / "elsewhere.py", "x = 1\n")
        (pack_root / "scripts" / "deep_link.py").symlink_to(elsewhere)
        _write(
            pack_root / "scripts" / "node_support.py",
            NODE_SUPPORT + "\nimport deep_link\n",
        )
        self._patched(tmp_path, "deep_link.py")

        with pytest.raises(PatchedCopyRefused):
            find_patched_copy(tmp_path, "run-1", _node())

    def test_two_modules_sharing_a_file_name_are_not_repairable_by_a_flat_copy(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        _write(pack_root / "scripts" / "pkg" / "sibling_module.py", "x = 1\n")
        _write(
            pack_root / "scripts" / "node_support.py", NODE_SUPPORT + "import pkg.sibling_module\n"
        )
        self._patched(tmp_path, "sibling_module.py")

        with pytest.raises(PatchedCopyRefused):
            find_patched_copy(tmp_path, "run-1", _node())


class TestShadowTree:
    def _shadow(self, tmp_path: Path, files: dict[str, str]):
        pack_root = _install_pack(tmp_path)
        for name, body in files.items():
            _write(patched_copy_directory(tmp_path, "run-1", "node") / name, body)
        copy = find_patched_copy(tmp_path, "run-1", _node())
        assert copy is not None
        shadow = build_shadow_pack_root(
            patched_pack_root_directory(tmp_path, "run-1", "node"), copy, pack_root
        )
        return pack_root, copy, shadow

    def test_script_and_modules_are_regular_copies_and_other_entries_are_linked(self, tmp_path):
        pack_root, _copy, shadow = self._shadow(tmp_path, {"deep_module.py": DEEP_FIXED})

        for relative in (
            "scripts/node.py",
            "scripts/node_support.py",
            "scripts/sibling_module.py",
            "projection/scripts/deep_module.py",
        ):
            assert (shadow / relative).is_file() and not (shadow / relative).is_symlink()
        assert (shadow / "projection/scripts/deep_module.py").read_text() == DEEP_FIXED
        assert (pack_root / "projection/scripts/deep_module.py").read_text() == DEEP_BROKEN
        assert (shadow / "manifest.json").is_symlink()

    def test_a_script_only_patch_builds_the_shadow_tree_and_runs_from_it(self, tmp_path):
        _install_pack(tmp_path)
        node_dir = patched_copy_directory(tmp_path, "run-1", "node")
        _write(node_dir / "node.py", NODE_SCRIPT.replace("print(run())", "print('patched')"))

        with node_patched_copy_overlay(tmp_path, "run-1", _node()):
            script = overlay_script_path()
            assert script is not None and script.is_file() and not script.is_symlink()
            assert script.read_text().endswith("print('patched')\n")
            assert overlay_pack_root() is not None

    def test_the_patched_module_wins_and_an_unpatched_sibling_still_imports(self, tmp_path):
        _pack_root, copy, shadow = self._shadow(tmp_path, {"deep_module.py": DEEP_FIXED})
        assert copy.own_pack_path is not None

        completed = subprocess.run(
            [sys.executable, str(shadow / copy.own_pack_path)],
            capture_output=True,
            text=True,
            env={**os.environ, "ARTALIZED_PACK_ROOT": str(shadow)},
            check=False,
        )

        assert completed.stdout.strip() == "deep-repaired+sibling-ok", completed.stderr
