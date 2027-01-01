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

"""Unit tests for the REQ-PIPELINE-071 stubbed-run node-body dispatch.

Two layers are covered:

- Direct unit tests of `_stub_dispatch_node` and its helpers (branch/channel
  override resolution, typed-value synthesis, schema resolution) -- fast,
  no subprocess, exercising the dispatch DECISION logic in isolation.
- A handful of full `run_pipeline` integration tests proving the mechanism
  actually wires into real dispatch/routing/activation: a forced logic
  branch reaches the expected terminal node, a forced plain-node value sizes
  a downstream dynamic fan-out, and a typed script/agent output lands in the
  variable store exactly as the real (non-stub) path would leave it.

The `agent` + `mock_bound_skills` branch (AC-005: actually executing a
shipped mock workflow) is deliberately NOT re-verified end-to-end here via a
real subprocess: that requires the `artalized-mock-agent` and
`artalized-mcp-server` binaries and sandbox tooling this component's own
`uv sync` does not install (they live in the sibling `mock`/`server`
packages, wired together only by the repo's unified dev venv). Here the
dispatch DECISION to call `_execute_mock_agent` with the mock-resolved
skill/pack is verified via a monkeypatched `_execute_mock_agent` (asserting
the call arguments); the real subprocess path is exercised by the
CI-enumeration test (`test_stub_run_shipped_pipelines.py`) against actual
shipped mock-binding pipelines in the environment where those binaries
exist.
"""

import json
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.models import (
    NodeType,
    PipelineConfig,
    PipelineNode,
    ScriptOutputsConfig,
)
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.runner import (
    NodeExecutionError,
    StubRunConfig,
    _stub_dispatch_node,
    _stub_resolve_output_schema,
    _stub_routed_channel,
    disable_stub_run,
    enable_stub_run,
    stub_run_active,
    synthesize_stub_value,
)
from artalized_pipeline.state import SQLiteStateStore

_minimal_pipeline = h.minimal_pipeline
_write_model_mapping = h.write_model_mapping
_write_pipeline = h.write_pipeline


def _make_config(nodes: list[PipelineNode]) -> PipelineConfig:
    return PipelineConfig(id="stub-test", nodes=nodes)


class TestStubRunActivation:
    def test_inactive_by_default(self):
        assert stub_run_active() is False

    def test_enable_then_disable(self):
        enable_stub_run(StubRunConfig())
        try:
            assert stub_run_active() is True
        finally:
            disable_stub_run()
        assert stub_run_active() is False

    def test_disable_is_a_noop_when_not_active(self):
        disable_stub_run()
        assert stub_run_active() is False


class TestSynthesizeStubValue:
    @pytest.mark.parametrize(
        "field_type, expected",
        [
            ("string", "stub:score"),
            ("number", 0),
            ("boolean", True),
            ("object", {}),
            ("list", ["stub:score"]),
        ],
    )
    def test_scalar_and_container_types(self, field_type, expected):
        assert synthesize_stub_value(OutputField(type=field_type), "score") == expected

    def test_enum_returns_first_declared_value(self):
        field_spec = OutputField(type="enum", values=("approve", "reject"))
        assert synthesize_stub_value(field_spec, "decision") == "approve"

    def test_enum_with_no_values_falls_back_to_placeholder_string(self):
        field_spec = OutputField(type="enum", values=())
        assert synthesize_stub_value(field_spec, "decision") == "stub:decision"

    def test_deterministic_across_calls(self):
        field_spec = OutputField(type="string")
        first = synthesize_stub_value(field_spec, "summary")
        second = synthesize_stub_value(field_spec, "summary")
        assert first == second


class TestStubResolveOutputSchema:
    def test_script_node_with_typed_outputs(self):
        node = PipelineNode(
            id="analyse",
            type=NodeType.SCRIPT,
            script="echo hi",
            output_schema={"score": OutputField(type="number")},
        )
        schema = _stub_resolve_output_schema(node, Path("/nonexistent"))
        assert schema == {"score": OutputField(type="number")}

    def test_script_node_with_no_typed_outputs_is_empty(self):
        node = PipelineNode(id="run", type=NodeType.SCRIPT, script="echo hi")
        assert _stub_resolve_output_schema(node, Path("/nonexistent")) == {}

    def test_agent_node_with_inline_prompt_schema(self):
        node = PipelineNode(
            id="analyse",
            type=NodeType.AGENT,
            prompt="do it",
            output_schema={"summary": OutputField(type="string")},
        )
        schema = _stub_resolve_output_schema(node, Path("/nonexistent"))
        assert schema == {"summary": OutputField(type="string")}

    def test_agent_node_with_missing_contract_file_is_empty(self, tmp_path):
        node = PipelineNode(id="analyse", type=NodeType.AGENT, contract="nope:missing")
        assert _stub_resolve_output_schema(node, tmp_path) == {}

    def test_logic_node_declares_no_typed_outputs(self):
        node = PipelineNode(id="gate", type=NodeType.AGENT_ROUTER, contract="noop:pass")
        assert _stub_resolve_output_schema(node, Path("/nonexistent")) == {}


class TestStubRoutedChannel:
    def test_override_selects_declared_channel(self):
        node = PipelineNode(
            id="check",
            type=NodeType.SCRIPT,
            script="exit 0",
            outputs_config=ScriptOutputsConfig(
                mode="return_code", map={"0": "success", "1": "failure"}
            ),
        )
        stub = StubRunConfig(branch_overrides={"check": "failure"})
        assert _stub_routed_channel(node, stub) == "failure"

    def test_no_override_uses_declared_default(self):
        node = PipelineNode(
            id="check",
            type=NodeType.SCRIPT,
            script="exit 0",
            outputs_config=ScriptOutputsConfig(
                mode="return_code",
                map={"0": "success", "1": "failure"},
                default="success",
            ),
        )
        stub = StubRunConfig()
        assert _stub_routed_channel(node, stub) == "success"

    def test_no_override_and_no_default_uses_first_map_value(self):
        node = PipelineNode(
            id="check",
            type=NodeType.SCRIPT,
            script="exit 0",
            outputs_config=ScriptOutputsConfig(mode="return_code", map={"0": "success"}),
        )
        stub = StubRunConfig()
        assert _stub_routed_channel(node, stub) == "success"

    def test_override_naming_undeclared_channel_raises(self):
        node = PipelineNode(
            id="check",
            type=NodeType.SCRIPT,
            script="exit 0",
            outputs_config=ScriptOutputsConfig(mode="return_code", map={"0": "success"}),
        )
        stub = StubRunConfig(branch_overrides={"check": "not-a-channel"})
        with pytest.raises(NodeExecutionError, match="not one of its declared"):
            _stub_routed_channel(node, stub)


class TestStubDispatchNodeLogic:
    def test_no_active_stub_run_raises_assertion(self):
        node = PipelineNode(id="gate", type=NodeType.AGENT_ROUTER, contract="noop:pass")
        with pytest.raises(AssertionError):
            _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=["yes", "no"],
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )

    def test_logic_default_is_first_branch_key(self):
        node = PipelineNode(id="gate", type=NodeType.AGENT_ROUTER, contract="noop:pass")
        enable_stub_run(StubRunConfig())
        try:
            output, session_id = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=["yes", "no"],
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert (output, session_id) == ("yes", None)

    def test_logic_override_selects_named_branch(self):
        node = PipelineNode(id="gate", type=NodeType.AGENT_ROUTER, contract="noop:pass")
        enable_stub_run(StubRunConfig(branch_overrides={"gate": "no"}))
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=["yes", "no"],
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "no"

    def test_logic_override_naming_undeclared_key_raises(self):
        node = PipelineNode(id="gate", type=NodeType.AGENT_ROUTER, contract="noop:pass")
        enable_stub_run(StubRunConfig(branch_overrides={"gate": "maybe"}))
        try:
            with pytest.raises(NodeExecutionError, match="not one of its declared"):
                _stub_dispatch_node(
                    node,
                    _make_config([node]),
                    Path("/tmp"),
                    "pipe",
                    branch_keys=["yes", "no"],
                    run_id=None,
                    node_run_id=None,
                    registry=None,
                    upstream_input=None,
                    db_path=None,
                    exec_root=None,
                    variable_scope=None,
                    mcp_node_id=None,
                )
        finally:
            disable_stub_run()

    def test_logic_with_no_branch_keys_raises(self):
        node = PipelineNode(id="gate", type=NodeType.AGENT_ROUTER, contract="noop:pass")
        enable_stub_run(StubRunConfig())
        try:
            with pytest.raises(NodeExecutionError, match="no declared branch keys"):
                _stub_dispatch_node(
                    node,
                    _make_config([node]),
                    Path("/tmp"),
                    "pipe",
                    branch_keys=[],
                    run_id=None,
                    node_run_id=None,
                    registry=None,
                    upstream_input=None,
                    db_path=None,
                    exec_root=None,
                    variable_scope=None,
                    mcp_node_id=None,
                )
        finally:
            disable_stub_run()


class TestStubDispatchNodeScript:
    def test_plain_script_default_is_placeholder(self):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hi")
        enable_stub_run(StubRunConfig())
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "[stub] build"

    def test_plain_script_override_used_verbatim(self):
        # This is how a path sizes a downstream dynamic fan-out: force this
        # node's plain output to the exact newline-delimited item list.
        node = PipelineNode(id="producer", type=NodeType.SCRIPT, script="echo hi")
        enable_stub_run(StubRunConfig(branch_overrides={"producer": "a\nb\nc"}))
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "a\nb\nc"

    def test_typed_script_output_synthesized_as_json(self):
        node = PipelineNode(
            id="analyse",
            type=NodeType.SCRIPT,
            script="echo hi",
            output_schema={
                "decision": OutputField(type="enum", values=("approve", "reject")),
                "score": OutputField(type="number"),
            },
        )
        enable_stub_run(StubRunConfig())
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert json.loads(output) == {"decision": "approve", "score": 0}

    def test_routing_script_uses_stub_routed_channel(self):
        node = PipelineNode(
            id="check",
            type=NodeType.SCRIPT,
            script="exit 0",
            outputs_config=ScriptOutputsConfig(
                mode="return_code", map={"0": "success", "1": "failure"}
            ),
        )
        enable_stub_run(StubRunConfig(branch_overrides={"check": "failure"}))
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "failure"

    def test_no_llm_no_subprocess_side_effect(self, tmp_path, monkeypatch):
        """AC-001: a stubbed script node never spawns a subprocess."""
        called = False

        def _fail_if_called(*args, **kwargs):
            nonlocal called
            called = True
            raise AssertionError("stub dispatch must never spawn a real script")

        monkeypatch.setattr("artalized_pipeline.runner.execute_script_node", _fail_if_called)
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="touch /tmp/should-not-exist")
        enable_stub_run(StubRunConfig())
        try:
            _stub_dispatch_node(
                node,
                _make_config([node]),
                tmp_path,
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert called is False


class TestStubDispatchNodeAgent:
    def test_plain_agent_default_is_placeholder(self):
        node = PipelineNode(id="respond", type=NodeType.AGENT, prompt="hi")
        enable_stub_run(StubRunConfig())
        try:
            output, session_id = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "[stub] respond"
        assert session_id is None

    def test_agent_override_used_verbatim_and_skips_mock(self, monkeypatch):
        def _fail_if_called(**kwargs):
            raise AssertionError("override must take priority over mock execution")

        monkeypatch.setattr("artalized_pipeline.runner._execute_mock_agent", _fail_if_called)
        node = PipelineNode(id="respond", type=NodeType.AGENT, contract="pkg:respond")
        enable_stub_run(
            StubRunConfig(
                branch_overrides={"respond": "forced"},
                mock_bound_skills={"respond": ("mock:respond", "pkg")},
            )
        )
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "forced"

    def test_agent_with_mock_binding_delegates_to_execute_mock_agent(self, monkeypatch):
        """AC-005: a node the mock profile resolves is executed for real.

        Verifies the DISPATCH DECISION (which node/skill/pack are handed to
        the real mock-agent invocation), not the subprocess itself -- see the
        module docstring for why the real subprocess is exercised elsewhere.
        """
        captured = {}

        def _fake_execute_mock_agent(*, node, pipeline_id, workspace_root, **kwargs):
            captured["skill"] = node.skill
            captured["pack"] = node.pack
            captured["pipeline_id"] = pipeline_id
            return "mock output", None

        monkeypatch.setattr(
            "artalized_pipeline.runner._execute_mock_agent", _fake_execute_mock_agent
        )
        node = PipelineNode(id="respond", type=NodeType.AGENT, contract="pkg:respond")
        enable_stub_run(StubRunConfig(mock_bound_skills={"respond": ("mock:respond", "pkg")}))
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "mock output"
        assert captured == {"skill": "mock:respond", "pack": "pkg", "pipeline_id": "pipe"}

    def test_a_called_pipelines_node_sharing_an_id_gets_no_mock_from_the_caller(self, monkeypatch):
        """Two generated pipelines each have a ``body`` node: the map belongs to the pipeline it resolved."""

        def _fail_if_called(**kwargs):
            raise AssertionError("a callee node must not run the caller's scripted mock")

        monkeypatch.setattr("artalized_pipeline.runner._execute_mock_agent", _fail_if_called)
        node = PipelineNode(id="respond", type=NodeType.AGENT, contract="pkg:respond")
        enable_stub_run(
            StubRunConfig(
                mock_bound_skills={"respond": ("mock:respond", "pkg")},
                mock_bound_pipeline_id="the-caller",
            )
        )
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "[stub] respond"

    def test_interactive_agent_never_uses_mock_execution(self, monkeypatch):
        """An interactive node's mock scenario may block on human_input, which
        a stubbed run has no live responder for -- must fall back to
        synthesis, never real mock execution (would hang the run).
        """

        def _fail_if_called(**kwargs):
            raise AssertionError("interactive agent must never be driven through mock execution")

        monkeypatch.setattr("artalized_pipeline.runner._execute_mock_agent", _fail_if_called)
        node = PipelineNode(
            id="respond", type=NodeType.AGENT, contract="pkg:respond", interactive=True
        )
        enable_stub_run(StubRunConfig(mock_bound_skills={"respond": ("mock:respond", "pkg")}))
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                Path("/tmp"),
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=None,
                exec_root=None,
                variable_scope=None,
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        assert output == "[stub] respond"

    def test_typed_agent_output_seeded_into_variable_store(self, tmp_path):
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True)
        (contracts_dir / "respond.json").write_text(
            json.dumps({"name": "respond", "output": {"summary": {"type": "string"}}})
        )
        node = PipelineNode(id="respond", type=NodeType.AGENT, contract="respond")
        db_path = tmp_path / "state.db"
        enable_stub_run(StubRunConfig())
        try:
            output, _ = _stub_dispatch_node(
                node,
                _make_config([node]),
                tmp_path,
                "pipe",
                branch_keys=None,
                run_id=None,
                node_run_id=None,
                registry=None,
                upstream_input=None,
                db_path=db_path,
                exec_root=None,
                variable_scope="pipe",
                mcp_node_id=None,
            )
        finally:
            disable_stub_run()
        store = SQLiteStateStore(db_path)
        assert store.get_variable("pipe", "nodes.respond.output", "summary") == "stub:summary"

    def test_unsupported_node_type_raises(self):
        node = PipelineNode(id="sync", type=NodeType.MERGE)
        enable_stub_run(StubRunConfig())
        try:
            with pytest.raises(NodeExecutionError, match="unsupported type"):
                _stub_dispatch_node(
                    node,
                    _make_config([node]),
                    Path("/tmp"),
                    "pipe",
                    branch_keys=None,
                    run_id=None,
                    node_run_id=None,
                    registry=None,
                    upstream_input=None,
                    db_path=None,
                    exec_root=None,
                    variable_scope=None,
                    mcp_node_id=None,
                )
        finally:
            disable_stub_run()


# ---------------------------------------------------------------------------
# Integration: the mechanism wired through the real `run_pipeline` entry point
# ---------------------------------------------------------------------------


class TestStubRunIntegration:
    """Drives a real `run_pipeline` call with stub dispatch active.

    Uses no `identity_store` (matching how the REQ-PIPELINE-071 stub-run
    driver calls it -- AC-013: no run/node_run rows), so completion is read
    back via the legacy `engine_node_executions` tracking that
    `get_completed_node_ids`/`get_node_output` expose regardless.
    """

    def test_forced_logic_branch_reaches_expected_terminal(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.gate.approve}"},
                    },
                    "right": {
                        "type": "script",
                        "script": "echo right",
                        "input": {"upstream_output": "${nodes.gate.reject}"},
                    },
                }
            ),
        )
        pipeline_id = "test-pipeline"
        store = SQLiteStateStore(tmp_path / "state.db")
        store.register_pipeline(pipeline_id, str(tmp_path.resolve()))

        enable_stub_run(StubRunConfig(branch_overrides={"gate": "reject"}))
        try:
            run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
        finally:
            disable_stub_run()

        completed = store.get_completed_node_ids(pipeline_id, run_id=pipeline_id)
        assert "right" in completed
        assert "left" not in completed

    def test_forced_plain_value_sizes_dynamic_fan_out(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "printf 'a\\nb\\n'"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "stub_arity": 3,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        pipeline_id = "test-pipeline"
        store = SQLiteStateStore(tmp_path / "state.db")
        store.register_pipeline(pipeline_id, str(tmp_path.resolve()))

        enable_stub_run(StubRunConfig(branch_overrides={"producer": "one\ntwo\nthree"}))
        try:
            run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
        finally:
            disable_stub_run()

        rows = store.get_instance_rows(pipeline_id, "regions", run_id=pipeline_id)
        assert len(rows) == 3

    def test_typed_script_output_reaches_downstream_consumer(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "report": {
                        "type": "script",
                        "script": "echo report",
                        "input": {"score": "${nodes.analyse.score}"},
                    },
                }
            ),
        )
        pipeline_id = "test-pipeline"
        store = SQLiteStateStore(tmp_path / "state.db")
        store.register_pipeline(pipeline_id, str(tmp_path.resolve()))

        enable_stub_run(StubRunConfig())
        try:
            run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
        finally:
            disable_stub_run()

        completed = store.get_completed_node_ids(pipeline_id, run_id=pipeline_id)
        assert "report" in completed

    def test_review_node_auto_approves_instead_of_blocking(self, tmp_path):
        """A `review` node is a HITL pause structural to `run_pipeline` itself
        (not routed through `_dispatch_node`), so it needs its own stub-mode
        short-circuit in engine.py -- without it, `wait_for_review_decision`
        blocks forever on a live human response a stub run has none of.
        """
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"output": "stdout"},
                    },
                    "gate": {
                        "type": "review",
                        "input": {"subject": "${nodes.producer.output}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"upstream_output": "${nodes.gate.output}"},
                    },
                }
            ),
        )
        pipeline_id = "test-pipeline"
        store = SQLiteStateStore(tmp_path / "state.db")
        store.register_pipeline(pipeline_id, str(tmp_path.resolve()))

        enable_stub_run(StubRunConfig())
        try:
            # No timeout mechanism exists at this layer -- a regression here
            # would hang the test suite itself rather than fail cleanly. The
            # CI enumeration test (test_stub_run_shipped_pipelines.py) is
            # what actually exercises this against real shipped pipelines
            # (review-gate.yaml) with the process-level safety net a full
            # pytest run provides.
            run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
        finally:
            disable_stub_run()

        completed = store.get_completed_node_ids(pipeline_id, run_id=pipeline_id)
        assert {"producer", "gate", "after"} <= completed
