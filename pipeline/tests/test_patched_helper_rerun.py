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

"""REQ-PIPELINE-099: a patched node re-run covers the helper scripts a node's wrapper runs.

A generated wrapper node keeps its logic in a helper script it reaches through
``"$ARTALIZED_PACK_ROOT"/scripts/<file>``. The runs below execute real scripts: only
the Agent Watchdog's recovery skill invocation is replaced (by a function that
writes the patched copy as node-repair would), and every node execution is
delegated to the real ``runner.execute_node``.
"""

import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline import runner
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.patched_assets import (
    PatchedCopyRefused,
    find_patched_copy,
    installed_helper_files,
    node_patched_copy_overlay,
    overlay_pack_root,
    overlay_read_grants,
    patched_copy_directory,
    patched_pack_root_directory,
)
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.watchdog_repair import (
    EVIDENCE_SCHEMA_VERSION,
    FailedNodeEvidence,
    build_repair_inputs,
    installed_helper_paths,
    installed_source_paths,
)

PIPELINE_ID = "test-pipeline"
RECOVERY_SUFFIX = "__agent_watchdog_recovery"
WRAPPER_NAME = "wrapper.sh"
HELPER_NAME = "helper.py"
HELPER_PACK_PATH = f"scripts/{HELPER_NAME}"
WRAPPER_SCRIPT = '#!/bin/sh\nexec "$ARTALIZED_PACK_ROOT"/scripts/helper.py\n'
BROKEN_HELPER = (
    "#!/usr/bin/env python3\nimport sys\nsys.stderr.write('helper-broken')\nsys.exit(1)\n"
)
FIXED_HELPER = "#!/usr/bin/env python3\nprint('helper-repaired')\n"

_real_execute_node = runner.execute_node


def _write_executable(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    path.chmod(0o755)
    return path


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _install_pack(workspace: Path, *, wrapper: str = WRAPPER_SCRIPT) -> Path:
    """Install the authored pack `testpack` with a wrapper and its broken helper."""
    pack_root = workspace / ".artalized" / "packs" / "testpack"
    (pack_root / "manifest.json").parent.mkdir(parents=True, exist_ok=True)
    (pack_root / "manifest.json").write_text(
        json.dumps({"name": "testpack", "ai_tool": "artalized-mock-agent"})
    )
    _write_executable(pack_root / "scripts" / WRAPPER_NAME, wrapper)
    _write_executable(pack_root / "scripts" / HELPER_NAME, BROKEN_HELPER)
    (pack_root / "pipelines").mkdir(parents=True, exist_ok=True)
    return pack_root


def _wrapper_node() -> PipelineNode:
    return PipelineNode(
        id="wrapper", type=NodeType.SCRIPT, script=f"testpack:scripts/{WRAPPER_NAME}"
    )


def _write_wrapper_pipeline(workspace: Path, pack_root: Path) -> Path:
    h.write_contract(workspace, "recovery-skill")
    return h.write_pipeline(
        pack_root / "pipelines",
        h.minimal_pipeline(
            {
                "wrapper": {
                    "type": "script",
                    "script": f"testpack:scripts/{WRAPPER_NAME}",
                    "outputs": {"output": "stdout"},
                },
                "after": {
                    "type": "script",
                    "script": "cat",
                    "input": {"upstream_output": "${nodes.wrapper.output}"},
                },
            },
            watchdog={"skill": "recovery-skill"},
        ),
    )


def _start_run(tmp_path: Path):
    store = h.make_store(tmp_path)
    h.register(store, PIPELINE_ID)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(PIPELINE_ID, "main")
    run = identity_store.create_run(
        pipeline_id=PIPELINE_ID,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return store, identity_store, run["id"]


def _supply_patched_copy(tmp_path: Path, files: dict[str, str], node_id: str = "wrapper"):
    """Return an `execute_node` stand-in that writes a patched copy on the watchdog's turn."""
    recovery_node_id = f"{node_id}{RECOVERY_SUFFIX}"

    def side_effect(node, *args, **kwargs):
        if node.id != recovery_node_id:
            return _real_execute_node(node, *args, **kwargs)
        directory = patched_copy_directory(tmp_path, kwargs["run_id"], node_id)
        for name, body in files.items():
            _write_executable(directory / name, body)
        return ("", None)

    return side_effect


def _run(tmp_path: Path, pipeline_path: Path, files: dict[str, str]):
    store, identity_store, run_id = _start_run(tmp_path)
    with patch(
        "artalized_pipeline.engine.execute_node",
        side_effect=_supply_patched_copy(tmp_path, files),
    ):
        result = run_pipeline(
            PIPELINE_ID,
            pipeline_path,
            tmp_path,
            store,
            run_id=run_id,
            identity_store=identity_store,
        )
    return result, store, identity_store, run_id


class TestHelperDiscovery:
    """AC-001: the installed sources of a node include the helpers its script runs."""

    @pytest.mark.parametrize(
        "reference",
        [
            '"$ARTALIZED_PACK_ROOT"/scripts/helper.py',
            "$ARTALIZED_PACK_ROOT/scripts/helper.py",
            '"${ARTALIZED_PACK_ROOT}/scripts/helper.py"',
            '"${ARTALIZED_PACK_ROOT}"/scripts/helper.py',
            "${ARTALIZED_PACK_ROOT}/scripts/helper.py --tag x",
        ],
    )
    def test_each_spelling_of_the_pack_root_reference_finds_the_helper(self, tmp_path, reference):
        pack_root = _install_pack(tmp_path, wrapper=f"#!/bin/sh\nexec {reference}\n")

        helpers = installed_helper_files(tmp_path, _wrapper_node())

        assert helpers == {HELPER_PACK_PATH: pack_root / "scripts" / HELPER_NAME}

    def test_the_scan_is_deterministic_and_lists_every_helper_once_by_name(self, tmp_path):
        pack_root = _install_pack(
            tmp_path,
            wrapper=(
                '#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/helper.py\n'
                '"$ARTALIZED_PACK_ROOT"/scripts/helper.py\n'
                '"$ARTALIZED_PACK_ROOT"/scripts/another.py\n'
            ),
        )
        _write_executable(pack_root / "scripts" / "another.py", "print(1)\n")

        helpers = installed_helper_files(tmp_path, _wrapper_node())

        assert list(helpers) == ["scripts/another.py", "scripts/helper.py"]

    @pytest.mark.parametrize(
        "reference",
        [
            '"$ARTALIZED_PACK_ROOT"/scripts/other/helper.py',
            '"$ARTALIZED_PACK_ROOT"/scripts/shared/nested/helper.py',
            '"$ARTALIZED_PACK_ROOT"/scripts/other/shared/helper.py',
            '"$ARTALIZED_PACK_ROOT"/scripts/../helper.py',
            '"$ARTALIZED_PACK_ROOT"/helper.py',
        ],
    )
    def test_a_reference_outside_scripts_and_scripts_shared_is_not_a_helper(
        self, tmp_path, reference
    ):
        pack_root = _install_pack(tmp_path, wrapper=f"#!/bin/sh\n{reference}\n")
        for relative in (
            "other/helper.py",
            "shared/nested/helper.py",
            "other/shared/helper.py",
        ):
            _write_executable(pack_root / "scripts" / relative, "print(1)\n")
        _write_executable(pack_root / "helper.py", "print(1)\n")

        assert installed_helper_files(tmp_path, _wrapper_node()) == {}

    def test_a_reference_to_a_missing_file_is_not_a_helper(self, tmp_path):
        _install_pack(tmp_path, wrapper='#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/ghost.py\n')

        assert installed_helper_files(tmp_path, _wrapper_node()) == {}

    def test_a_node_without_a_script_file_has_no_helpers(self, tmp_path):
        _install_pack(tmp_path)
        inline = PipelineNode(
            id="inline",
            type=NodeType.SCRIPT,
            script='"$ARTALIZED_PACK_ROOT"/scripts/helper.py',
        )
        command = PipelineNode(
            id="command",
            type=NodeType.SCRIPT,
            command='"$ARTALIZED_PACK_ROOT"/scripts/helper.py',
        )

        assert installed_helper_files(tmp_path, inline) == {}
        assert installed_helper_files(tmp_path, command) == {}

    def test_the_scan_reads_the_installed_wrapper_never_a_patched_copy(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        _write_executable(pack_root / "scripts" / "other.py", "print(1)\n")
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(
            directory / WRAPPER_NAME, '#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/other.py\n'
        )
        _write_executable(directory / "other.py", "print(2)\n")

        with pytest.raises(PatchedCopyRefused) as refused:
            find_patched_copy(tmp_path, "run-1", _wrapper_node())

        assert refused.value.refused_path == "other.py"

    def test_a_helper_sharing_the_scripts_file_name_in_another_directory_is_still_listed(
        self, tmp_path
    ):
        pack_root = _install_pack(tmp_path)
        nested_wrapper = pack_root / "scripts" / "nested" / HELPER_NAME
        _write_executable(nested_wrapper, WRAPPER_SCRIPT)
        node = PipelineNode(
            id="wrapper", type=NodeType.SCRIPT, script=f"testpack:scripts/nested/{HELPER_NAME}"
        )

        helpers = installed_helper_files(tmp_path, node)

        assert helpers == {HELPER_PACK_PATH: pack_root / "scripts" / HELPER_NAME}

    def test_a_script_running_itself_through_the_pack_root_is_not_its_own_helper(self, tmp_path):
        pack_root = _install_pack(
            tmp_path, wrapper='#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/wrapper.sh --again\n'
        )

        assert installed_helper_files(tmp_path, _wrapper_node()) == {}
        assert (pack_root / "scripts" / WRAPPER_NAME).is_file()

    def test_a_node_without_helpers_has_unchanged_installed_sources(self, tmp_path):
        _install_pack(tmp_path, wrapper="#!/bin/sh\necho no-helper\n")

        paths = installed_source_paths(tmp_path, _wrapper_node(), "testpack")

        assert set(paths) == {"script", "context", "contract"}
        assert installed_helper_paths(tmp_path, _wrapper_node()) == {}


def _failed_evidence(node: PipelineNode) -> FailedNodeEvidence:
    return FailedNodeEvidence(
        pipeline_id=PIPELINE_ID,
        node=node,
        run_id="run-1",
        run_key="run-1",
        variable_scope=None,
        failed_node_run_id="node-run-1",
        failure_reason="boom",
        failure_evidence="",
        resolved_inputs={},
        stdin=None,
        output=None,
        output_detail=None,
        node_pack="testpack",
    )


class TestHelperEvidenceAndStaging:
    """AC-001 and AC-002 (staging half): the evidence names each helper and the worktree is staged with it."""

    def _evidence_document(self, tmp_path: Path) -> dict:
        _install_pack(tmp_path)
        inputs = build_repair_inputs(
            tmp_path,
            None,
            _failed_evidence(_wrapper_node()),
            attempt_number=1,
            max_attempts=1,
            previous_attempt_note=None,
        )
        return json.loads(Path(inputs["evidence_file"]).read_text()), inputs

    def test_the_evidence_names_each_helper_by_file_name_and_installed_path(self, tmp_path):
        document, _inputs = self._evidence_document(tmp_path)

        installed = (
            tmp_path / ".artalized" / "packs" / "testpack" / "scripts" / HELPER_NAME
        ).resolve()
        assert document["version"] == EVIDENCE_SCHEMA_VERSION
        assert [row["name"] for row in document["helper_files"]] == [HELPER_NAME]
        assert document["helper_files"][0]["installed_path"] == str(installed)
        assert Path(document["source_paths"]["script"]).name == WRAPPER_NAME

    def test_the_helper_is_staged_under_its_own_name_beside_the_other_installed_files(
        self, tmp_path
    ):
        document, _inputs = self._evidence_document(tmp_path)

        staged = Path(document["helper_files"][0]["staged_path"])
        assert staged.name == HELPER_NAME
        assert staged.read_text() == BROKEN_HELPER
        assert staged.stat().st_mode & 0o111
        assert staged.parent.parent == Path(document["staged_paths"]["script"]).parent.parent

    def test_the_helper_never_appears_under_a_key_a_reader_that_predates_helpers_maps(
        self, tmp_path
    ):
        document, inputs = self._evidence_document(tmp_path)

        assert set(document["source_paths"]) == {"script", "context", "contract"}
        assert set(document["staged_paths"]) == {"script", "context", "contract"}
        assert set(json.loads(inputs["source_paths"])) == {"script", "context", "contract"}

    def test_a_node_without_helpers_records_an_empty_helper_list(self, tmp_path):
        _install_pack(tmp_path, wrapper="#!/bin/sh\necho none\n")
        inputs = build_repair_inputs(
            tmp_path,
            None,
            _failed_evidence(_wrapper_node()),
            attempt_number=1,
            max_attempts=1,
            previous_attempt_note=None,
        )

        document = json.loads(Path(inputs["evidence_file"]).read_text())

        assert document["helper_files"] == []


class TestPatchedCopyMayCarryAHelper:
    """AC-003: a copy may carry a helper the node runs and still refuses any other path."""

    def test_a_copy_carrying_the_helper_is_accepted_and_names_it(self, tmp_path):
        _install_pack(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / HELPER_NAME, FIXED_HELPER)

        copy = find_patched_copy(tmp_path, "run-1", _wrapper_node())

        assert copy is not None
        assert copy.helpers == (HELPER_NAME,)
        assert copy.replaced_files == (HELPER_NAME,)

    @pytest.mark.parametrize("extra_name", ["unrelated.py", "node.yaml", "shared.py"])
    def test_a_copy_carrying_any_other_path_is_still_refused(self, tmp_path, extra_name):
        pack_root = _install_pack(tmp_path)
        _write_executable(pack_root / "scripts" / "shared.py", "print(1)\n")
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / HELPER_NAME, FIXED_HELPER)
        _write_executable(directory / extra_name, "print(2)\n")

        with pytest.raises(PatchedCopyRefused) as refused:
            find_patched_copy(tmp_path, "run-1", _wrapper_node())

        assert refused.value.refused_path == extra_name

    def test_the_shadow_pack_root_holds_the_patched_helper_and_links_the_rest(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        (pack_root / "nodes").mkdir()
        _write_executable(pack_root / "scripts" / "sibling.py", "print('sibling')\n")
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / HELPER_NAME, FIXED_HELPER)
        installed_digest = _digest(pack_root / "scripts" / HELPER_NAME)

        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            shadow = overlay_pack_root()
            grants = overlay_read_grants()

        assert shadow == patched_pack_root_directory(tmp_path, "run-1", "wrapper")
        assert shadow is not None
        assert (shadow / "scripts" / HELPER_NAME).read_text() == FIXED_HELPER
        assert not (shadow / "scripts" / HELPER_NAME).is_symlink()
        assert (shadow / "scripts" / WRAPPER_NAME).resolve() == (
            pack_root / "scripts" / WRAPPER_NAME
        ).resolve()
        assert (shadow / "scripts" / "sibling.py").is_symlink()
        assert (shadow / "nodes").resolve() == (pack_root / "nodes").resolve()
        assert (shadow / "manifest.json").is_symlink()
        assert directory in grants and shadow in grants
        assert _digest(pack_root / "scripts" / HELPER_NAME) == installed_digest
        assert overlay_pack_root() is None

    def test_a_nested_sub_run_gets_its_own_shadow_root_apart_from_its_parents(self, tmp_path):
        _install_pack(tmp_path)
        child_scope = "run-1/invoke_child"
        child_directory = patched_copy_directory(tmp_path, "run-1", "wrapper", child_scope)
        _write_executable(child_directory / HELPER_NAME, FIXED_HELPER)

        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node(), child_scope):
            shadow = overlay_pack_root()

        parent_root = patched_pack_root_directory(tmp_path, "run-1", "wrapper")
        assert shadow == patched_pack_root_directory(tmp_path, "run-1", "wrapper", child_scope)
        assert shadow != parent_root
        assert shadow is not None and shadow.parent.name == "invoke_child"
        assert shadow.parent.parent.name == "sub-runs"
        assert not parent_root.exists()

    def test_a_current_shadow_root_is_reused_and_a_stale_one_is_rebuilt(self, tmp_path):
        _install_pack(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / HELPER_NAME, FIXED_HELPER)
        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            shadow = overlay_pack_root()
        assert shadow is not None
        marker = shadow / "in-use.marker"
        marker.write_text("a running sibling relies on this root")

        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            assert marker.is_file()

        _write_executable(directory / HELPER_NAME, FIXED_HELPER + "# changed\n")
        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            assert not marker.exists()
            assert (shadow / "scripts" / HELPER_NAME).read_text().endswith("# changed\n")

    def test_output_validation_never_builds_the_shadow_root(self, tmp_path):
        _install_pack(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / HELPER_NAME, FIXED_HELPER)

        with node_patched_copy_overlay(
            tmp_path, "run-1", _wrapper_node(), with_shadow_pack_root=False
        ):
            assert overlay_pack_root() is None

        assert not patched_pack_root_directory(tmp_path, "run-1", "wrapper").exists()

    def test_a_shadow_root_that_cannot_be_built_fails_the_node_instead_of_crashing(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)
        store, identity_store, run_id = _start_run(tmp_path)
        blocked = patched_pack_root_directory(tmp_path, run_id, "wrapper").parent
        blocked.parent.mkdir(parents=True, exist_ok=True)
        blocked.write_text("a file where the shadow roots' directory must be\n")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=_supply_patched_copy(tmp_path, {HELPER_NAME: FIXED_HELPER}),
        ):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    PIPELINE_ID,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run_id,
                    identity_store=identity_store,
                )

        incidents = store.list_incidents(run_id=run_id)
        assert len(incidents) == 1
        assert "shadow pack root" in incidents[0]["suggested_fix"]

    def test_a_copy_without_a_helper_builds_no_shadow_root(self, tmp_path):
        _install_pack(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "wrapper")
        _write_executable(directory / WRAPPER_NAME, "#!/bin/sh\necho patched\n")

        with node_patched_copy_overlay(tmp_path, "run-1", _wrapper_node()):
            assert overlay_pack_root() is None

        assert not patched_pack_root_directory(tmp_path, "run-1", "wrapper").exists()


class TestRealEngineWrapperAndHelperRepair:
    """AC-006: a wrapper node whose helper is broken is repaired by patching the helper."""

    def test_the_patched_helper_runs_the_parent_run_continues_and_nothing_installed_changes(
        self, tmp_path
    ):
        pack_root = _install_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)
        wrapper_digest = _digest(pack_root / "scripts" / WRAPPER_NAME)
        helper_digest = _digest(pack_root / "scripts" / HELPER_NAME)

        result, store, identity_store, run_id = _run(
            tmp_path, pipeline_path, {HELPER_NAME: FIXED_HELPER}
        )

        assert "helper-repaired" in result
        assert store.get_pipeline(PIPELINE_ID)["status"] != "failed"
        assert store.list_incidents(run_id=run_id) == []
        assert _digest(pack_root / "scripts" / WRAPPER_NAME) == wrapper_digest
        assert _digest(pack_root / "scripts" / HELPER_NAME) == helper_digest
        assert (pack_root / "scripts" / HELPER_NAME).read_text() == BROKEN_HELPER
        node_runs = [
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "wrapper"
        ]
        assert [node_run["status"] for node_run in node_runs] == ["completed"]
        detail = json.loads(node_runs[0]["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert detail["patched_copy"]["replaced_files"] == [HELPER_NAME]
        after = [
            node_run
            for node_run in identity_store.list_node_runs(run_id)
            if node_run["node_id"] == "after"
        ]
        assert [node_run["status"] for node_run in after] == ["completed"]

    def test_a_helper_patch_that_does_not_fix_the_failure_fails_the_node_and_the_incident_says_so(
        self, tmp_path
    ):
        pack_root = _install_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)

        with pytest.raises(NodeExecutionError):
            _run(tmp_path, pipeline_path, {HELPER_NAME: "#!/bin/sh\nexit 3\n"})

        assert (pack_root / "scripts" / HELPER_NAME).read_text() == BROKEN_HELPER

    def test_a_patched_helper_still_finds_the_sibling_module_it_imports(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        _write_executable(pack_root / "scripts" / "sibling_module.py", "VALUE = 'from-sibling'\n")
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)
        importing_helper = (
            "#!/usr/bin/env python3\nimport sibling_module\nprint(sibling_module.VALUE)\n"
        )

        result, _store, _identity_store, _run_id = _run(
            tmp_path, pipeline_path, {HELPER_NAME: importing_helper}
        )

        assert "from-sibling" in result

    def test_a_patched_copy_with_another_path_fails_the_node_before_anything_runs(self, tmp_path):
        pack_root = _install_pack(tmp_path)
        pipeline_path = _write_wrapper_pipeline(tmp_path, pack_root)

        with pytest.raises(NodeExecutionError):
            _run(tmp_path, pipeline_path, {HELPER_NAME: FIXED_HELPER, "stray.py": "print(1)\n"})

        assert (pack_root / "scripts" / HELPER_NAME).read_text() == BROKEN_HELPER
