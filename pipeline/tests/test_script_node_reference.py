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

"""A script node's optional ``reference`` document (REQ-PIPELINE-125 AC-001).

The field names a pack-relative Markdown file that explains the step the script runs. Startup
refuses a reference that resolves nowhere, and on a run where the script succeeds the file reaches
neither the script process nor any agent node: it is read only when the Agent Watchdog repairs a
failed node.
"""

import json
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.assistant_backends import (
    AgentInvocation,
    AgentRouterInvocation,
    AssistantBackend,
    BackendCapabilities,
    registered_backend,
)
from artalized_pipeline.engine import (
    PipelineStartupError,
    _parse_node,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)

REFERENCE_PROSE = "REFERENCE-PROSE-MARKER: retry once when the remote is busy."
REFERENCE_PATH = "docs/step-reference.md"


def _script_raw(**extra) -> dict:
    return {"type": "script", "script": "echo hello", **extra}


def _write_reference(workspace: Path, relative: str = REFERENCE_PATH) -> None:
    path = workspace / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(REFERENCE_PROSE + "\n")


def _pipeline(workspace: Path, nodes: dict) -> Path:
    h.write_model_mapping(workspace)
    return h.write_pipeline(workspace, h.minimal_pipeline(nodes))


class TestTheReferenceFieldIsParsed:
    def test_a_script_node_keeps_the_reference_it_declares(self) -> None:
        node = _parse_node("step", _script_raw(reference=REFERENCE_PATH))

        assert node.reference == REFERENCE_PATH

    def test_a_pack_address_is_kept_as_written(self) -> None:
        node = _parse_node("step", _script_raw(reference="demo-pack:nodes/p/step/reference.md"))

        assert node.reference == "demo-pack:nodes/p/step/reference.md"

    def test_a_script_node_with_no_reference_has_none(self) -> None:
        node = _parse_node("step", _script_raw())

        assert node.reference is None

    @pytest.mark.parametrize(
        "bad",
        ["", "   ", 5, ["a.md"], "notes.txt", "/etc/passwd.md", "../outside.md", "a/../../b.md"],
    )
    def test_a_malformed_reference_is_refused(self, bad) -> None:
        with pytest.raises(ValueError, match="reference"):
            _parse_node("step", _script_raw(reference=bad))

    @pytest.mark.parametrize("node_type", ["agent", "pipeline", "start"])
    def test_only_a_script_node_may_declare_one(self, node_type) -> None:
        raw = {
            "agent": {"type": "agent", "prompt": "do it"},
            "pipeline": {"type": "pipeline", "pipeline": "child"},
            "start": {"type": "start", "run_lane": "main"},
        }[node_type]

        with pytest.raises(ValueError, match="reference.*'script' nodes only"):
            _parse_node("step", {**raw, "reference": REFERENCE_PATH})


class TestStartupRefusesAReferenceThatDoesNotResolve:
    def test_a_reference_that_resolves_starts(self, tmp_path) -> None:
        _write_reference(tmp_path)
        pipeline_path = _pipeline(
            tmp_path, {"step": _script_raw(reference=REFERENCE_PATH, outputs={"output": "stdout"})}
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert next(n for n in config.nodes if n.id == "step").reference == REFERENCE_PATH

    def test_an_unresolvable_reference_is_refused_naming_the_node_and_the_address(
        self, tmp_path
    ) -> None:
        pipeline_path = _pipeline(tmp_path, {"step": _script_raw(reference="docs/missing.md")})

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(refusal.value)
        assert "node 'step'" in message
        assert "reference" in message
        assert "docs/missing.md" in message

    def test_a_pack_address_to_a_missing_file_is_refused(self, tmp_path) -> None:
        pipeline_path = _pipeline(
            tmp_path, {"step": _script_raw(reference="not-installed:nodes/p/step/reference.md")}
        )

        with pytest.raises(PipelineStartupError, match="node 'step'.*reference"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_a_loaded_config_carries_the_declaration(self, tmp_path) -> None:
        pipeline_path = _pipeline(tmp_path, {"step": _script_raw(reference=REFERENCE_PATH)})

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert config.nodes[0].reference == REFERENCE_PATH


class TestTheSchemaAcceptsTheField:
    @pytest.mark.parametrize(
        "relative",
        [
            ".artalized/schemas/pipeline.schema.json",
            "pipeline/.artalized/schemas/pipeline.schema.json",
            "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json",
        ],
    )
    def test_every_schema_copy_declares_the_reference_property(self, relative) -> None:
        repository = Path(__file__).resolve().parents[2]
        schema = json.loads((repository / relative).read_text())

        node_properties = schema["definitions"]["node"]["properties"]

        assert node_properties["reference"]["type"] == "string"

    def test_the_schema_copies_stay_identical(self) -> None:
        repository = Path(__file__).resolve().parents[2]
        texts = {
            (repository / relative).read_text()
            for relative in (
                ".artalized/schemas/pipeline.schema.json",
                "pipeline/.artalized/schemas/pipeline.schema.json",
                "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json",
            )
        }

        assert len(texts) == 1


_BACKEND_NAME = "reference-spy"


class PromptRecordingBackend(AssistantBackend):
    """An assistant that records every prompt-bearing field it is handed."""

    name = _BACKEND_NAME
    capabilities = BackendCapabilities(
        records_sessions=False, requires_agent_directory=False, execution="subprocess"
    )

    def __init__(self) -> None:
        self.seen: list[str] = []

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        # The agent's own node and the values it is handed; the run-wide config also lists
        # every node, so it is left out of what counts as delivered to this agent.
        self.seen.append(
            repr(
                (
                    inv.node.prompt,
                    inv.node.additional_context,
                    inv.interpolated_inputs,
                    inv.named_inputs,
                )
            )
        )
        return "agent-done", None

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        raise NotImplementedError


@pytest.fixture
def backend():
    double = PromptRecordingBackend()
    with registered_backend(double):
        yield double


class TestTheReferenceIsNeverDeliveredOnASuccessfulRun:
    def test_neither_the_script_nor_a_downstream_agent_receives_the_text(
        self, tmp_path, backend
    ) -> None:
        _write_reference(tmp_path)
        script = "env | sort; cat docs/unrelated.txt 2>/dev/null || true; echo ran-ok"
        nodes = {
            "step": {
                "type": "script",
                "script": script,
                "reference": REFERENCE_PATH,
                "outputs": {"output": "stdout"},
            },
            "after": {
                "type": "agent",
                "prompt": "continue",
                "input": {"upstream_output": "${nodes.step.output}"},
            },
        }
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "test-pipeline", "default", {}, ai_tool=_BACKEND_NAME)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        store = h.make_store(tmp_path)
        h.register(store, "pipe-reference-success")

        run_pipeline("pipe-reference-success", pipeline_path, tmp_path, store)

        assert backend.seen, "the downstream agent must have run"
        assert all(REFERENCE_PROSE not in prompt for prompt in backend.seen)
        assert all("step-reference.md" not in prompt for prompt in backend.seen)
        assert any("ran-ok" in prompt for prompt in backend.seen)
        recorded_output = _step_output(store, "pipe-reference-success")
        assert "ran-ok" in recorded_output
        assert REFERENCE_PROSE not in recorded_output
        assert "REFERENCE" not in recorded_output.replace("ARTALIZED", "")


def _step_output(store, pipeline_id: str) -> str:
    """The recorded output of the ``step`` node's latest run."""
    return store.get_node_output(pipeline_id, "step") or ""
