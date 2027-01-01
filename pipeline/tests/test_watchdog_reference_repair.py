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

"""The Agent Watchdog hands a failed script node's reference text to the repair (REQ-PIPELINE-125 AC-002).

A script node that declares ``reference:`` and fails under a bound watchdog starts the repair with
the reference text beside the failure diagnostic: as the ``node_reference`` input of a repair
pipeline (and whole in the evidence file), and in the injected prompt of a skill-bound watchdog.
A node with no reference hands over an empty input. The tests force a real script failure through
the real engine, the way ``test_watchdog_repair_pipeline`` does.
"""

import json
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.patched_assets import repair_evidence_path
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.watchdog_repair import (
    BOUNDED_INPUT_MAX_BYTES,
    REPAIR_INPUT_NAMES,
    FailedNodeEvidence,
    build_repair_inputs,
)
from tests.test_watchdog_repair_pipeline import (
    PIPELINE_ID,
    _run,
    _startup_error,
    _write_repair_pipeline,
    _write_script,
)

REFERENCE_PATH = "docs/flaky-reference.md"
REFERENCE_TEXT = (
    "Deploys the release. Outcome `ready` means the target answered; retry once when the target "
    "reports it is busy, never when credentials are refused.\n"
)
INSTALLED_SCRIPT = "echo installed-broken >&2\nexit 1\n"


def _build_workspace(
    workspace: Path, *, reference: str | None = REFERENCE_PATH, text: str = REFERENCE_TEXT
) -> None:
    _write_script(workspace / "scripts" / "flaky.sh", INSTALLED_SCRIPT)
    node: dict = {
        "type": "script",
        "script": "scripts/flaky.sh",
        "outputs": {"output": "stdout"},
        "input": {"sample": "${pipeline.sample}"},
    }
    if reference is not None:
        (workspace / reference).parent.mkdir(parents=True, exist_ok=True)
        (workspace / reference).write_text(text)
        node["reference"] = reference
    h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            {"flaky": node},
            inputs={
                "sample": {"type": "text", "label": "sample", "source": "external", "default": "x"}
            },
            watchdog={"pipeline": "repair-fixture", "max_attempts": 1},
        ),
    )


class TestTheRepairPipelineReceivesTheReference:
    def test_a_forced_script_failure_hands_the_reference_text_to_the_repair_input(
        self, tmp_path
    ) -> None:
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path)

        _run(tmp_path)

        captured = json.loads((tmp_path / "captured-inputs.json.1").read_text())
        assert captured["node_reference"] == REFERENCE_TEXT
        assert "installed-broken" in captured["failure_reason"]

    def test_the_evidence_file_holds_the_whole_reference_text(self, tmp_path) -> None:
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path)

        _result, _store, _identity_store, run_id = _run(tmp_path)

        evidence = json.loads(repair_evidence_path(tmp_path, run_id, "flaky").read_text())
        assert evidence["reference_text"] == REFERENCE_TEXT

    def test_a_node_without_a_reference_hands_over_an_empty_input(self, tmp_path) -> None:
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path, reference=None)

        _result, _store, _identity_store, run_id = _run(tmp_path)

        captured = json.loads((tmp_path / "captured-inputs.json.1").read_text())
        assert captured["node_reference"] == ""
        evidence = json.loads(repair_evidence_path(tmp_path, run_id, "flaky").read_text())
        assert evidence["reference_text"] == ""

    def test_a_long_reference_is_cut_in_the_input_and_whole_in_the_evidence_file(
        self, tmp_path
    ) -> None:
        long_text = "x" * (BOUNDED_INPUT_MAX_BYTES * 2) + "\nTAIL-MARKER\n"
        _write_repair_pipeline(tmp_path)
        _build_workspace(tmp_path, text=long_text)

        _result, _store, _identity_store, run_id = _run(tmp_path)

        captured = json.loads((tmp_path / "captured-inputs.json.1").read_text())
        assert len(captured["node_reference"].encode("utf-8")) <= BOUNDED_INPUT_MAX_BYTES
        assert "TAIL-MARKER" not in captured["node_reference"]
        assert "truncated" in captured["node_reference"]
        evidence = json.loads(repair_evidence_path(tmp_path, run_id, "flaky").read_text())
        assert evidence["reference_text"] == long_text

    def test_the_input_is_one_of_the_names_the_engine_passes(self) -> None:
        assert "node_reference" in REPAIR_INPUT_NAMES


REGION_REFERENCE = """Deploys to ${config.mode}.
<!-- if: mode == "strict" -->
Never retry; a refusal is final.
<!-- else -->
Retry once when the target is busy.
<!-- fi -->
"""
RESOLVED_REGION_REFERENCE = "Deploys to strict.\n\nNever retry; a refusal is final.\n"


class TestTheReferenceResolvesLikeInstructionText:
    """REQ-PIPELINE-143: regions and sites resolve from the run's settings; consumers get the resolved text."""

    def _declare_mode(self, workspace: Path, text: str = REGION_REFERENCE) -> None:
        _write_repair_pipeline(workspace)
        _build_workspace(workspace, text=text)
        (workspace / "pipeline.config.json").write_text(json.dumps({"mode": "strict"}))

    def test_the_repair_receives_the_resolved_text_and_the_node_run_records_the_decisions(
        self, tmp_path
    ) -> None:
        self._declare_mode(tmp_path)

        _result, _store, identity_store, run_id = _run(tmp_path)

        captured = json.loads((tmp_path / "captured-inputs.json.1").read_text())
        assert captured["node_reference"] == RESOLVED_REGION_REFERENCE
        evidence = json.loads(repair_evidence_path(tmp_path, run_id, "flaky").read_text())
        assert evidence["reference_text"] == RESOLVED_REGION_REFERENCE
        record = json.loads(identity_store.list_node_runs(run_id)[0]["prompt_resolution"])
        assert [(r["source"], r["branch"], r["kept"]) for r in record["regions"]] == [
            ("reference", "if", True),
            ("reference", "else", False),
        ]
        assert [(s["source"], s["setting"], s["value"]) for s in record["substitutions"]] == [
            ("reference", "mode", "strict")
        ]

    @pytest.mark.parametrize(
        ("text", "named"),
        [
            ('<!-- if: ghost == "a" -->\nx\n<!-- fi -->', ["flaky", "reference", "ghost"]),
            ("Mode ${config.ghost}", ["flaky", "reference", "${config.ghost}"]),
            ('<!-- if: mode == "strict" -->\nx\n', ["flaky", "reference", "not closed"]),
        ],
    )
    def test_a_bad_region_or_site_is_refused_at_startup_naming_the_node(
        self, tmp_path, text, named
    ) -> None:
        self._declare_mode(tmp_path, text)

        message = _startup_error(tmp_path)

        for fragment in named:
            assert fragment in message


class TestBuildRepairInputsCarriesTheReference:
    def test_the_composed_inputs_hold_the_text_beside_the_failure(self, tmp_path) -> None:
        node = PipelineNode(id="step", type=NodeType.SCRIPT, script="echo hi")
        evidence = FailedNodeEvidence(
            pipeline_id="p",
            node=node,
            run_id="run-1",
            run_key="run-1",
            variable_scope=None,
            failed_node_run_id=None,
            failure_reason="exit 1",
            failure_evidence="",
            resolved_inputs={},
            stdin=None,
            output=None,
            output_detail=None,
            node_pack=None,
            reference_text=REFERENCE_TEXT,
        )

        inputs = build_repair_inputs(
            tmp_path,
            None,
            evidence,
            attempt_number=1,
            max_attempts=1,
            previous_attempt_note=None,
        )

        assert inputs["node_reference"] == REFERENCE_TEXT
        assert inputs["failure_reason"] == "exit 1"


class TestTheSkillBoundWatchdogPromptCarriesTheReference:
    def _run_failing_step(self, tmp_path, *, reference: str | None) -> str:
        h.write_contract(tmp_path, "recovery-skill")
        node: dict = {"type": "script", "script": "exit 1"}
        if reference is not None:
            (tmp_path / reference).parent.mkdir(parents=True, exist_ok=True)
            (tmp_path / reference).write_text(REFERENCE_TEXT)
            node["reference"] = reference
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {"step": node}, watchdog={"skill": "recovery-skill", "enabled": True}
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, PIPELINE_ID)
        captured: dict[str, str] = {}

        def side_effect(node, *args, **kwargs):
            if node.id == "step__agent_watchdog_recovery":
                captured["text"] = node.additional_context
                return ("no signal", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline(PIPELINE_ID, pipeline_path, tmp_path, store)
        return captured["text"]

    def test_the_prompt_renders_the_reference_text_as_facts(self, tmp_path) -> None:
        text = self._run_failing_step(tmp_path, reference=REFERENCE_PATH)

        assert "Reference for this step" in text
        assert "retry once when the target reports it is busy" in text

    def test_a_node_without_a_reference_adds_no_section(self, tmp_path) -> None:
        text = self._run_failing_step(tmp_path, reference=None)

        assert "Reference for this step" not in text
