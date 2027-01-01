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

"""The pipeline-level `state_probe:` block and the probe result contract (REQ-PIPELINE-136 AC-004)."""

import json
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.entry_plan import (
    STATE_PROBE_TIMEOUT_SECONDS,
    EntryPlanRefusal,
)
from artalized_pipeline.models import StateProbeConfig
from artalized_pipeline.run_continuation import REASON_CODES
from artalized_pipeline.state_probe_result import (
    NODE_DONE,
    NODE_NOT_DONE,
    NODE_UNDECIDED,
    StateProbeResultError,
    parse_state_probe_result,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
_NODES = {"step": {"type": "script", "script": "echo ok"}}


def _pipeline_path(tmp_path: Path, **declarations: object) -> Path:
    return h.write_yaml(tmp_path, h.minimal_pipeline(_NODES, **declarations))


class TestStateProbeBlock:
    def test_a_script_probe_is_parsed_onto_the_config(self, tmp_path: Path) -> None:
        pipeline_path = _pipeline_path(tmp_path, state_probe={"script": "probe.sh"})

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.state_probe == StateProbeConfig(script="probe.sh")

    def test_a_command_probe_with_capabilities_is_parsed(self, tmp_path: Path) -> None:
        pipeline_path = _pipeline_path(
            tmp_path,
            state_probe={"command": "git status --short", "capabilities": {"network": True}},
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.state_probe is not None
        assert config.state_probe.command == "git status --short"
        assert config.state_probe.capabilities is not None
        assert config.state_probe.capabilities.network is True

    def test_a_pipeline_without_a_probe_has_none(self, tmp_path: Path) -> None:
        config = validate_pipeline_startup(tmp_path, _pipeline_path(tmp_path))

        assert config.state_probe is None

    @pytest.mark.parametrize(
        "block",
        [
            {"script": "a.sh", "command": "b"},
            {},
            {"capabilities": {"network": True}},
            {"script": "a.sh", "timeout": 5},
            {"script": "a.sh", "agent": "x"},
            "probe.sh",
            ["probe.sh"],
        ],
        ids=["both", "neither", "capabilities-only", "timeout", "unknown-key", "string", "list"],
    )
    def test_a_malformed_block_refuses_the_pipeline_naming_it(
        self, tmp_path: Path, block: object
    ) -> None:
        pipeline_path = _pipeline_path(tmp_path, state_probe=block)

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "state_probe" in str(refusal.value)
        assert "test-pipeline" in str(refusal.value)

    def test_a_pack_address_that_does_not_resolve_refuses_the_pipeline(
        self, tmp_path: Path
    ) -> None:
        pipeline_path = _pipeline_path(tmp_path, state_probe={"script": "nopack:scripts/probe.sh"})

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "state_probe" in str(refusal.value)
        assert "nopack" in str(refusal.value)


class TestProbeTimeLimit:
    def test_a_probe_keeps_a_limit_while_a_step_has_none(self) -> None:
        assert STATE_PROBE_TIMEOUT_SECONDS == 3600


class TestRefusalCodes:
    def test_the_refusal_codes_are_a_separate_namespace_from_the_reason_codes(self) -> None:
        refusals = {member.value for member in EntryPlanRefusal}

        assert {
            "unknown_node",
            "not_closed",
            "missing_upstream_output",
            "invalid_output",
            "session_unavailable",
            "region_incomplete",
            "probe_failed",
            "probe_changed_workspace",
            "probe_invalid",
            "state_contradiction",
            "entry_undecided",
            "no_state_probe",
            "work_exists",
        } == refusals
        assert refusals & set(REASON_CODES) == {"session_unavailable", "region_incomplete"}


def _result(**overrides: object) -> dict:
    document: dict = {
        "schema_version": 1,
        "nodes": {
            "built": {
                "state": "done",
                "outputs": {"branch": "feature/x"},
                "evidence": [{"kind": "file", "locator": "out/spec.md"}],
            },
            "tested": {"state": "not_done"},
            "shipped": {"state": "undecided"},
        },
        "contradictions": [
            {"nodes": ["built", "tested"], "statement": "tests exist, build absent"}
        ],
    }
    document.update(overrides)
    return document


class TestProbeResult:
    def test_a_result_of_each_kind_is_parsed(self) -> None:
        result = parse_state_probe_result(json.dumps(_result()))

        assert result.state_of("built") == NODE_DONE
        assert result.nodes["built"].outputs == {"branch": "feature/x"}
        assert result.nodes["built"].evidence[0].kind == "file"
        assert result.state_of("tested") == NODE_NOT_DONE
        assert result.state_of("shipped") == NODE_UNDECIDED
        assert result.contradictions[0].nodes == ("built", "tested")

    def test_a_node_the_probe_does_not_list_is_undecided(self) -> None:
        result = parse_state_probe_result(json.dumps(_result()))

        assert result.state_of("never-mentioned") == NODE_UNDECIDED

    @pytest.mark.parametrize(
        "document",
        [
            _result(schema_version=2),
            _result(nodes={"a": {"state": "done", "outputs": {}, "evidence": []}}),
            _result(nodes={"a": {"state": "done", "outputs": {}}}),
            _result(nodes={"a": {"state": "maybe"}}),
            _result(contradictions=[{"nodes": [], "statement": "x"}]),
            _result(contradictions=[{"nodes": ["a"]}]),
            _result(unexpected=True),
            [],
        ],
        ids=[
            "version",
            "done-without-evidence",
            "done-evidence-missing",
            "state",
            "contradiction-without-nodes",
            "contradiction-without-statement",
            "unknown-key",
            "not-an-object",
        ],
    )
    def test_a_document_that_fails_the_schema_is_refused(self, document: object) -> None:
        with pytest.raises(StateProbeResultError):
            parse_state_probe_result(json.dumps(document))

    def test_text_that_is_not_json_is_refused(self) -> None:
        with pytest.raises(StateProbeResultError):
            parse_state_probe_result("not json")


SCHEMA_COPIES = [
    ".artalized/schemas/pipeline.schema.json",
    "pipeline/.artalized/schemas/pipeline.schema.json",
    "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json",
]


class TestSchemaCopies:
    @pytest.mark.parametrize("relative", SCHEMA_COPIES)
    def test_every_shipped_copy_declares_the_block(self, relative: str) -> None:
        schema = json.loads((REPOSITORY_ROOT / relative).read_text())

        block = schema["properties"]["pipeline"]["properties"]["state_probe"]

        assert block["additionalProperties"] is False
        assert set(block["properties"]) == {"script", "command", "capabilities"}

    def test_the_copies_stay_identical(self) -> None:
        texts = {(REPOSITORY_ROOT / relative).read_text() for relative in SCHEMA_COPIES}

        assert len(texts) == 1

    def test_the_published_result_schema_is_the_one_the_parser_checks_against(self) -> None:
        published = (
            REPOSITORY_ROOT
            / "pipeline/artalized_pipeline/templates/artalized/schemas/state-probe-result.schema.json"
        )

        assert json.loads(published.read_text())["properties"]["schema_version"]["const"] == 1
