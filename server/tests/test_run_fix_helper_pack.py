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

"""The run-fix-helper pack on the scripted mock profile (REQ-PLATFORM-083 AC-002, AC-003).

Each test runs the real pipeline as an `artalized-engine` worker, with the review gate decided
through the isolated run's state database.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tests.run_fix_helper_world import (
    FAILED_RUN_ID,
    drive,
    latest_apply_result,
    seed_workspace,
    sha256_of,
    snapshot,
    write_failure_context,
    write_file,
)

SCRIPT_PATH = "scripts/build.py"
BROKEN = "print('DEMO-BROKEN')\n"
FIXED = "print('DEMO-FIXED')\n"


def _approve(_index: int, _proposal: dict):
    return ("approved", None)


@pytest.fixture()
def workspace(tmp_path) -> Path:
    root = seed_workspace(tmp_path)
    write_file(root, SCRIPT_PATH, BROKEN)
    write_file(root, "pipelines/build.yaml", "pipeline:\n  id: build\n  marker: DEMO-BROKEN\n")
    return root


class TestLabelsAndRemedyKinds:
    """AC-002: each label and each remedy kind, never more than one remedy."""

    def test_diff_remedy_against_the_script_is_written_on_approval(self, workspace) -> None:
        context = write_failure_context(workspace)
        code, proposals, status, db_path = drive(workspace, context, _approve)

        assert (code, status) == (0, "completed"), status
        proposal = proposals[0]
        assert proposal["label"] == "fix_proposed"
        assert proposal["remedy"]["kind"] == "diff"
        assert proposal["remedy"]["file"] == SCRIPT_PATH
        assert proposal["cause"]
        assert (workspace / SCRIPT_PATH).read_text(encoding="utf-8") == FIXED
        result = latest_apply_result(db_path)
        assert result["applied"] is True and result["file"] == SCRIPT_PATH

    def test_inputs_remedy_carries_the_corrected_values_and_writes_nothing(self, workspace) -> None:
        context = write_failure_context(workspace, failure_reason="MOCK-INPUTS bad count")
        before = snapshot(workspace)

        code, proposals, _, db_path = drive(workspace, context, _approve)

        assert code == 0
        assert proposals[0]["remedy"] == {
            "kind": "inputs",
            "summary": "Use a valid count",
            "inputs": {"count": "3"},
        }
        assert snapshot(workspace) == before
        assert latest_apply_result(db_path)["applied"] is False

    def test_grant_remedy_carries_the_owner_command_and_writes_nothing(self, workspace) -> None:
        context = write_failure_context(workspace, failure_reason="MOCK-GRANT denied")
        before = snapshot(workspace)

        code, proposals, _, db_path = drive(workspace, context, _approve)

        remedy = proposals[0]["remedy"]
        assert code == 0
        assert remedy["kind"] == "grant"
        assert remedy["command"] == "artalized pack grant --capability network --pack demo"
        assert snapshot(workspace) == before
        assert latest_apply_result(db_path)["applied"] is False

    def test_explanation_only_carries_the_cause_and_no_remedy(self, workspace) -> None:
        context = write_failure_context(workspace, failure_reason="MOCK-EXPLAIN upstream down")

        code, proposals, _, db_path = drive(workspace, context, _approve)

        assert code == 0
        proposal = proposals[0]
        assert proposal["label"] == "explanation_only"
        assert proposal["remedy"] is None and proposal["followup"] is None
        assert "no safe automatic fix" in proposal["cause"]
        assert latest_apply_result(db_path)["remedy"] is None

    def test_a_script_owned_by_a_first_party_pack_is_explained_not_diffed(self, workspace) -> None:
        context = write_failure_context(workspace, script_first_party=True)

        _, proposals, _, _ = drive(workspace, context, _approve)

        assert proposals[0]["label"] == "explanation_only"
        assert proposals[0]["remedy"] is None
        assert SCRIPT_PATH in proposals[0]["cause"]


class TestApprovalGate:
    """AC-003: nothing changes before approval; edits, stale targets and pack copies."""

    def test_rejected_or_abandoned_proposal_leaves_the_workspace_byte_identical(
        self, workspace
    ) -> None:
        context = write_failure_context(workspace)
        before = snapshot(workspace)

        _, proposals, _, _ = drive(workspace, context, lambda *_: None)

        assert len(proposals) == 1
        assert snapshot(workspace) == before

    def test_an_edited_remedy_is_applied_as_edited(self, workspace) -> None:
        context = write_failure_context(workspace)
        edited = "print('hand edited')\n"

        def decide(index: int, _proposal: dict):
            return (
                ("rejected", json.dumps({"edited_content": edited}))
                if index == 0
                else ("approved", None)
            )

        code, proposals, _, _ = drive(workspace, context, decide)

        assert code == 0 and len(proposals) == 2
        assert proposals[1]["edited"] is True
        assert (workspace / SCRIPT_PATH).read_text(encoding="utf-8") == edited

    def test_a_target_changed_since_the_proposal_is_refused_not_overwritten(
        self, workspace
    ) -> None:
        context = write_failure_context(workspace)
        changed = "print('changed by someone else')\n"

        def decide(_index: int, _proposal: dict):
            (workspace / SCRIPT_PATH).write_text(changed, encoding="utf-8")
            return ("approved", None)

        code, _, status, _ = drive(workspace, context, decide)

        assert code != 0
        assert "changed since the proposal" in status
        assert (workspace / SCRIPT_PATH).read_text(encoding="utf-8") == changed

    def test_a_diff_to_a_first_party_pack_pipeline_goes_to_its_copy(self, workspace) -> None:
        pack_yaml = ".artalized/packs-fetched/demo/pipelines/build.yaml"
        pack_text = "pipeline:\n  id: build\n  marker: DEMO-BROKEN\n"
        write_file(workspace, pack_yaml, pack_text)
        context = write_failure_context(
            workspace,
            failure_reason="MOCK-PIPELINE",
            pipeline_path=pack_yaml,
            pipeline_text=pack_text,
            pipeline_first_party=True,
            pipeline_config="demo:pipelines/build.yaml",
        )
        before_pack = (workspace / pack_yaml).read_bytes()

        code, proposals, _, db_path = drive(workspace, context, _approve)

        copy = ".artalized/pipelines/build.yaml"
        assert code == 0
        assert proposals[0]["remedy"]["file"] == copy
        assert proposals[0]["remedy"]["redirected"] is True
        assert (workspace / copy).read_text(encoding="utf-8") == pack_text.replace(
            "DEMO-BROKEN", "DEMO-FIXED"
        )
        assert (workspace / pack_yaml).read_bytes() == before_pack
        assert latest_apply_result(db_path)["followup"]["kind"] == "new_trigger"


class TestDriverRefusals:
    """The driver refuses an answer that is not exactly one remedy, without running the engine."""

    @pytest.fixture()
    def driver(self, tmp_path, monkeypatch):
        scripts = (
            Path(__file__).resolve().parents[2] / "packs/artalized/nodes/run-fix-helper/scripts"
        )
        monkeypatch.syspath_prepend(str(scripts))
        import run_fix_helper_pipeline

        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))
        monkeypatch.delenv("ARTALIZED_ADDITIONAL_CONTEXT", raising=False)

        def run(step: str, inputs: dict) -> tuple[int, dict]:
            input_file, output_file = tmp_path / "in.json", tmp_path / "out.json"
            input_file.write_text(json.dumps(inputs), encoding="utf-8")
            output_file.unlink(missing_ok=True)
            monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
            monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
            code = run_fix_helper_pipeline.main([step])
            return code, json.loads(output_file.read_text()) if output_file.exists() else {}

        return run

    def test_two_remedies_in_one_answer_are_refused(self, driver, capsys) -> None:
        context = {"failed_run_id": FAILED_RUN_ID, "node_id": "build", "pipeline": {}, "script": {}}
        code, _ = driver(
            "render",
            {
                "failure_context": json.dumps(context),
                "label": "fix_proposed",
                "cause": "c",
                "remedy_kind": "inputs",
                "corrected_inputs": json.dumps({"count": "3"}),
                "capability": "network",
                "pack": "demo",
            },
        )
        assert code == 1
        assert "exactly one remedy" in capsys.readouterr().err

    def test_a_context_file_outside_the_workspace_is_refused(
        self, driver, tmp_path, capsys
    ) -> None:
        outside = tmp_path.parent / "outside.json"
        outside.write_text("{}", encoding="utf-8")
        code, _ = driver("stage", {"failure_context_file": str(outside)})
        assert code == 1
        assert "outside the workspace" in capsys.readouterr().err

    def test_an_apply_target_inside_a_pack_is_refused(self, driver, capsys) -> None:
        proposal = {
            "label": "fix_proposed",
            "remedy": {"kind": "diff", "file": ".artalized/packs-fetched/demo/x.yaml"},
            "proposed_content": "x",
            "base_sha256": sha256_of(""),
        }
        code, _ = driver("apply", {"upstream_output": json.dumps(proposal)})
        assert code == 1
        assert "read-only pack" in capsys.readouterr().err


def test_the_helper_pipeline_is_not_user_invocable_and_grants_nothing() -> None:
    import yaml

    document = yaml.safe_load(
        (
            Path(__file__).resolve().parents[2] / "packs/artalized/pipelines/run-fix-helper.yaml"
        ).read_text()
    )
    assert document["pipeline"]["user_invocable"] is False
    assert not [node for node in document["pipeline"]["nodes"].values() if "capabilities" in node]
