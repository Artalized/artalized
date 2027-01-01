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

"""REQ-PIPELINE-100: self-repair covers the helper scripts a wrapper runs from ``scripts/shared``.

Three generated wrappers call a helper under ``scripts/shared/`` (``bootstrap.py``,
``feedback.py``). The runs below execute real scripts: only the Agent Watchdog's recovery skill
invocation is replaced (by a function that writes the patched copy as node-repair would), and
every node execution is delegated to the real ``runner.execute_node``.
"""

import hashlib
import json
from pathlib import Path

import pytest

from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.patched_assets import (
    PatchedCopyRefused,
    find_patched_copy,
    installed_helper_files,
    node_patched_copy_overlay,
    overlay_pack_root,
    patched_copy_directory,
    patched_pack_root_directory,
)
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.watchdog_repair import build_repair_inputs
from tests.test_patched_helper_rerun import (
    BROKEN_HELPER,
    FIXED_HELPER,
    WRAPPER_NAME,
    _failed_evidence,
    _run,
    _write_executable,
    _write_wrapper_pipeline,
)

SHARED_NAME = "shared_helper.py"
SHARED_PACK_PATH = f"scripts/shared/{SHARED_NAME}"
SHARED_WRAPPER = f'#!/bin/sh\nexec "$ARTALIZED_PACK_ROOT"/scripts/shared/{SHARED_NAME}\n'


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _install_shared_pack(workspace: Path, *, wrapper: str = SHARED_WRAPPER) -> Path:
    """Install the authored pack `testpack` whose wrapper runs a broken shared helper."""
    pack_root = workspace / ".artalized" / "packs" / "testpack"
    (pack_root / "manifest.json").parent.mkdir(parents=True, exist_ok=True)
    (pack_root / "manifest.json").write_text(
        json.dumps({"name": "testpack", "ai_tool": "artalized-mock-agent"})
    )
    _write_executable(pack_root / "scripts" / WRAPPER_NAME, wrapper)
    _write_executable(pack_root / "scripts" / "shared" / SHARED_NAME, BROKEN_HELPER)
    _write_executable(pack_root / "scripts" / "shared" / "sibling_module.py", "VALUE = 'sibling'\n")
    (pack_root / "pipelines").mkdir(parents=True, exist_ok=True)
    return pack_root


def _wrapper_node() -> PipelineNode:
    return PipelineNode(
        id="wrapper", type=NodeType.SCRIPT, script=f"testpack:scripts/{WRAPPER_NAME}"
    )


def _tree_digests(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): _digest(path)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


class TestSharedHelperDiscovery:
    """AC-001 and AC-004: the scan finds ``scripts/shared/<file>`` and nothing deeper."""

    @pytest.mark.parametrize(
        "reference",
        [
            f'"$ARTALIZED_PACK_ROOT"/scripts/shared/{SHARED_NAME}',
            f"$ARTALIZED_PACK_ROOT/scripts/shared/{SHARED_NAME}",
            f'"${{ARTALIZED_PACK_ROOT}}/scripts/shared/{SHARED_NAME}"',
            f'"${{ARTALIZED_PACK_ROOT}}"/scripts/shared/{SHARED_NAME} --tag x',
        ],
    )
    def test_each_spelling_finds_the_shared_helper_by_its_pack_relative_path(
        self, tmp_path, reference
    ):
        pack_root = _install_shared_pack(tmp_path, wrapper=f"#!/bin/sh\nexec {reference}\n")

        helpers = installed_helper_files(tmp_path, _wrapper_node())

        assert helpers == {SHARED_PACK_PATH: pack_root / "scripts" / "shared" / SHARED_NAME}

    def test_a_top_level_and_a_shared_helper_are_both_listed_and_ordered(self, tmp_path):
        pack_root = _install_shared_pack(
            tmp_path,
            wrapper=(
                f'#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/shared/{SHARED_NAME}\n'
                '"$ARTALIZED_PACK_ROOT"/scripts/top.py\n'
                f'"$ARTALIZED_PACK_ROOT"/scripts/shared/{SHARED_NAME}\n'
            ),
        )
        _write_executable(pack_root / "scripts" / "top.py", "print(1)\n")

        assert list(installed_helper_files(tmp_path, _wrapper_node())) == [
            "scripts/shared/shared_helper.py",
            "scripts/top.py",
        ]

    @pytest.mark.parametrize(
        "reference",
        [
            '"$ARTALIZED_PACK_ROOT"/scripts/other/shared_helper.py',
            '"$ARTALIZED_PACK_ROOT"/scripts/shared/nested/shared_helper.py',
            '"$ARTALIZED_PACK_ROOT"/scripts/shared/../shared_helper.py',
            '"$ARTALIZED_PACK_ROOT"/../outside/scripts/shared/shared_helper.py',
            '"$ARTALIZED_PACK_ROOT"/shared/shared_helper.py',
        ],
    )
    def test_a_path_outside_scripts_and_scripts_shared_is_not_a_helper(self, tmp_path, reference):
        pack_root = _install_shared_pack(tmp_path, wrapper=f"#!/bin/sh\n{reference}\n")
        for relative in ("other/shared_helper.py", "shared/nested/shared_helper.py"):
            _write_executable(pack_root / "scripts" / relative, "print(1)\n")
        _write_executable(pack_root / "shared" / SHARED_NAME, "print(1)\n")

        assert installed_helper_files(tmp_path, _wrapper_node()) == {}

    def test_a_linked_shared_helper_is_not_a_helper(self, tmp_path):
        pack_root = _install_shared_pack(tmp_path)
        target = tmp_path / "outside.py"
        target.write_text("print(1)\n")
        linked = pack_root / "scripts" / "shared" / SHARED_NAME
        linked.unlink()
        linked.symlink_to(target)

        assert installed_helper_files(tmp_path, _wrapper_node()) == {}


class TestSharedHelperEvidence:
    """AC-001: the evidence row names the helper with its pack path; staging is flat."""

    def _document(self, tmp_path: Path, pack_root_files: dict[str, str] | None = None) -> dict:
        pack_root = _install_shared_pack(
            tmp_path,
            wrapper=(
                f'#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/shared/{SHARED_NAME}\n'
                '"$ARTALIZED_PACK_ROOT"/scripts/top.py\n'
            ),
        )
        _write_executable(pack_root / "scripts" / "top.py", "print('top')\n")
        for relative, body in (pack_root_files or {}).items():
            _write_executable(pack_root / relative, body)
        inputs = build_repair_inputs(
            tmp_path,
            None,
            _failed_evidence(_wrapper_node()),
            attempt_number=1,
            max_attempts=1,
            previous_attempt_note=None,
        )
        return json.loads(Path(inputs["evidence_file"]).read_text())

    def test_each_row_carries_its_pack_relative_path_and_the_shared_one_is_staged_by_name(
        self, tmp_path
    ):
        document = self._document(tmp_path)

        rows = {row["pack_path"]: row for row in document["helper_files"]}
        assert sorted(rows) == [SHARED_PACK_PATH, "scripts/top.py"]
        shared = rows[SHARED_PACK_PATH]
        assert shared["name"] == SHARED_NAME
        assert shared["installed_path"].endswith(f"/scripts/shared/{SHARED_NAME}")
        staged = Path(shared["staged_path"])
        assert staged.name == SHARED_NAME
        assert staged.read_text() == BROKEN_HELPER
        assert staged.stat().st_mode & 0o111
        assert set(document["source_paths"]) == {"script", "context", "contract"}

    def test_two_helpers_sharing_a_file_name_are_both_named_so_the_collision_is_reportable(
        self, tmp_path
    ):
        pack_root = _install_shared_pack(
            tmp_path,
            wrapper=(
                f'#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/shared/{SHARED_NAME}\n'
                f'"$ARTALIZED_PACK_ROOT"/scripts/{SHARED_NAME}\n'
            ),
        )
        _write_executable(pack_root / "scripts" / SHARED_NAME, "print('top')\n")
        inputs = build_repair_inputs(
            tmp_path,
            None,
            _failed_evidence(_wrapper_node()),
            attempt_number=1,
            max_attempts=1,
            previous_attempt_note=None,
        )

        rows = json.loads(Path(inputs["evidence_file"]).read_text())["helper_files"]

        assert [row["name"] for row in rows] == [SHARED_NAME, SHARED_NAME]
        assert sorted(row["pack_path"] for row in rows) == sorted(
            [f"scripts/{SHARED_NAME}", SHARED_PACK_PATH]
        )


class TestPatchedCopyMayCarryASharedHelper:
    """AC-001, AC-004 and AC-005: acceptance, refusal and the shadow pack root."""

    def test_a_copy_carrying_the_shared_helper_by_bare_name_is_accepted(self, tmp_path):
        _install_shared_pack(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / SHARED_NAME, FIXED_HELPER)

        copy = find_patched_copy(tmp_path, "run-1", _wrapper_node())

        assert copy is not None
        assert copy.helpers == (SHARED_NAME,)
        assert copy.helper_pack_paths == ((SHARED_NAME, SHARED_PACK_PATH),)

    @pytest.mark.parametrize(
        "refused_path",
        ["shared/shared_helper.py", "sibling_module.py", "scripts/shared/shared_helper.py"],
    )
    def test_a_nested_path_or_an_unreferenced_sibling_is_refused(self, tmp_path, refused_path):
        _install_shared_pack(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / SHARED_NAME, FIXED_HELPER)
        _write_executable(directory / refused_path, "print(2)\n")

        with pytest.raises(PatchedCopyRefused) as refused:
            find_patched_copy(tmp_path, "run-1", _wrapper_node())

        assert refused.value.refused_path == refused_path

    def test_a_file_name_shared_with_a_top_level_helper_is_not_repairable_by_a_flat_copy(
        self, tmp_path
    ):
        pack_root = _install_shared_pack(
            tmp_path,
            wrapper=(
                f'#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/shared/{SHARED_NAME}\n'
                f'"$ARTALIZED_PACK_ROOT"/scripts/{SHARED_NAME}\n'
            ),
        )
        _write_executable(pack_root / "scripts" / SHARED_NAME, "print('top')\n")
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / SHARED_NAME, FIXED_HELPER)

        with pytest.raises(PatchedCopyRefused) as refused:
            find_patched_copy(tmp_path, "run-1", _wrapper_node())

        assert refused.value.refused_path == SHARED_NAME

    @pytest.mark.parametrize("reserved", ["context.md", "contract.json"])
    def test_a_shared_helper_named_like_the_brief_or_contract_is_not_a_helper_of_the_copy(
        self, tmp_path, reserved
    ):
        pack_root = _install_shared_pack(
            tmp_path, wrapper=f'#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/shared/{reserved}\n'
        )
        _write_executable(pack_root / "scripts" / "shared" / reserved, "x\n")
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / reserved, "patched\n")

        copy = find_patched_copy(tmp_path, "run-1", _wrapper_node())

        assert copy is not None and copy.helpers == ()

    def test_the_shadow_root_serves_the_patched_file_and_keeps_the_rest_of_shared_reachable(
        self, tmp_path
    ):
        pack_root = _install_shared_pack(tmp_path)
        _write_executable(pack_root / "scripts" / "top.py", "print('top')\n")
        (pack_root / "scripts" / "shared" / "pkg").mkdir()
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / SHARED_NAME, FIXED_HELPER)
        before = _tree_digests(pack_root)

        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            shadow = overlay_pack_root()

        assert shadow == patched_pack_root_directory(tmp_path, "run-1", "wrapper")
        assert shadow is not None
        patched = shadow / "scripts" / "shared" / SHARED_NAME
        assert patched.read_text() == FIXED_HELPER
        assert not patched.is_symlink() and patched.stat().st_mode & 0o111
        assert not (shadow / "scripts" / "shared").is_symlink()
        assert (shadow / "scripts" / "shared" / "sibling_module.py").resolve() == (
            pack_root / "scripts" / "shared" / "sibling_module.py"
        ).resolve()
        assert (shadow / "scripts" / "shared" / "pkg").resolve() == (
            pack_root / "scripts" / "shared" / "pkg"
        ).resolve()
        assert (shadow / "scripts" / WRAPPER_NAME).is_symlink()
        assert (shadow / "scripts" / "top.py").is_symlink()
        assert (pack_root / "scripts" / "shared" / SHARED_NAME).read_text() == BROKEN_HELPER
        assert _tree_digests(pack_root) == before

    def test_patching_a_top_level_helper_keeps_scripts_shared_one_link(self, tmp_path):
        pack_root = _install_shared_pack(
            tmp_path,
            wrapper='#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/top.py\n',
        )
        _write_executable(pack_root / "scripts" / "top.py", BROKEN_HELPER)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / "top.py", FIXED_HELPER)

        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            shadow = overlay_pack_root()

        assert shadow is not None
        assert (shadow / "scripts" / "shared").is_symlink()
        assert (shadow / "scripts" / "top.py").read_text() == FIXED_HELPER

    def test_a_current_root_is_reused_and_a_changed_shared_patch_rebuilds_it(self, tmp_path):
        _install_shared_pack(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / SHARED_NAME, FIXED_HELPER)
        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            shadow = overlay_pack_root()
        assert shadow is not None
        marker = shadow / "in-use.marker"
        marker.write_text("a running sibling relies on this root")

        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            assert marker.is_file()

        _write_executable(directory / SHARED_NAME, FIXED_HELPER + "# changed\n")
        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            assert not marker.exists()
            assert (shadow / "scripts" / "shared" / SHARED_NAME).read_text().endswith("changed\n")


SHARED_IMPORTING_HELPER = "#!/usr/bin/env python3\nimport sibling_module\nprint('shared-repaired', sibling_module.VALUE)\n"


class TestRealEngineWrapperAndSharedHelperRepair:
    """AC-003 and AC-005: a wrapper whose shared helper is broken is repaired by patching it."""

    def test_the_patched_shared_helper_runs_the_parent_continues_and_nothing_installed_changes(
        self, tmp_path
    ):
        pack_root = _install_shared_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)
        before = _tree_digests(pack_root)

        result, store, identity_store, run_id = _run(
            tmp_path, pipeline_path, {SHARED_NAME: SHARED_IMPORTING_HELPER}
        )

        assert "shared-repaired sibling" in result
        assert store.list_incidents(run_id=run_id) == []
        assert _tree_digests(pack_root) == before
        assert (pack_root / "scripts" / "shared" / SHARED_NAME).read_text() == BROKEN_HELPER
        wrapper_runs = [
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "wrapper"
        ]
        assert [node_run["status"] for node_run in wrapper_runs] == ["completed"]
        detail = json.loads(wrapper_runs[0]["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert detail["patched_copy"]["replaced_files"] == [SHARED_NAME]
        after = [
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "after"
        ]
        assert [node_run["status"] for node_run in after] == ["completed"]

    def test_no_residue_the_copy_is_flat_and_link_free_and_the_patch_shows_only_in_the_shadow_root(
        self, tmp_path
    ):
        pack_root = _install_shared_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)

        _result, _store, _identity_store, run_id = _run(
            tmp_path, pipeline_path, {SHARED_NAME: FIXED_HELPER}
        )

        directory = patched_copy_directory(tmp_path, run_id, "wrapper")
        entries = sorted(directory.rglob("*"))
        assert [entry.relative_to(directory).as_posix() for entry in entries] == [SHARED_NAME]
        assert not any(entry.is_symlink() for entry in entries)
        patched_matches = [
            path
            for path in tmp_path.rglob(SHARED_NAME)
            if not path.is_symlink() and path.read_text() == FIXED_HELPER
        ]
        shadow = patched_pack_root_directory(tmp_path, run_id, "wrapper")
        assert sorted(patched_matches) == sorted(
            [directory / SHARED_NAME, shadow / "scripts" / "shared" / SHARED_NAME]
        )

    def test_a_shared_patch_that_does_not_fix_the_failure_fails_the_node(self, tmp_path):
        pack_root = _install_shared_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)

        with pytest.raises(NodeExecutionError):
            _run(tmp_path, pipeline_path, {SHARED_NAME: "#!/bin/sh\nexit 3\n"})

        assert (pack_root / "scripts" / "shared" / SHARED_NAME).read_text() == BROKEN_HELPER

    def test_a_copy_carrying_a_nested_shared_path_fails_the_node_before_anything_runs(
        self, tmp_path
    ):
        pack_root = _install_shared_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)

        with pytest.raises(NodeExecutionError):
            _run(
                tmp_path,
                pipeline_path,
                {SHARED_NAME: FIXED_HELPER, "shared/stray.py": "print(1)\n"},
            )

        assert (pack_root / "scripts" / "shared" / SHARED_NAME).read_text() == BROKEN_HELPER
