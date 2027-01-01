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

import json
import sqlite3 as _sqlite3
import uuid
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import ids, pack_resolution
from artalized_pipeline.engine import (
    PipelineStartupError,
    _attempt_agent_watchdog_recovery,
    _build_node_output_detail,
    _compose_node_failure_reason,
    _stderr_tail,
    _validate_unique_node_ids,
    _WatchdogInvocationContext,
    _WatchdogRecoveryOutcome,
    _WatchdogRunBudget,
    activate_start_node,
    activate_watch_node,
    branch_keys_for_agent_router_node,
    load_pipeline_config,
    run_pipeline,
    scan_hitl_descriptors,
    scan_input_descriptors,
    topological_order,
    validate_config_payload,
    validate_inputs_payload,
    validate_pipeline_startup,
)
from artalized_pipeline.engine_config import AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR
from artalized_pipeline.identity import IdentityStore, NodeRunStatus, RunStatus, TriggerSource
from artalized_pipeline.ids import new_branch_id
from artalized_pipeline.model_mapping import DEFAULT_MODEL_IDS, load_model_mapping
from artalized_pipeline.models import (
    ConfigValueType,
    ContextMode,
    NodeType,
    PipelineConfig,
    PipelineInputType,
    PipelineNode,
    ScriptOutputsConfig,
    StartNodeConfig,
    WatchCondition,
    WatchNodeConfig,
)
from artalized_pipeline.output_schema import OUTPUT_VALIDATION_FAILED, OutputValidationError
from artalized_pipeline.runner import (
    InterpolatedInputTooLargeError,
    NodeExecutionError,
    ScriptedFixture,
    clear_scripted_fixture,
    register_scripted_fixture,
)
from artalized_pipeline.state import SQLiteStateStore, VariableSizeError
from artalized_pipeline.stub_paths import enumerate_paths, simulate_terminals
from artalized_pipeline.workspace import deploy_workspace

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
#
# The runtime test helpers (store/binding/workspace construction) live in the
# shared layer ``tests/_helpers.py`` (REQ-PIPELINE-052 AC-004). They are bound
# to the historic underscore names here so existing call sites continue to work
# without re-declaring the implementations.

_write_contract = h.write_contract
_write_model_mapping = h.write_model_mapping
_write_pipeline = h.write_pipeline
_minimal_pipeline = h.minimal_pipeline
_write_yaml = h.write_yaml
_write_default_binding = h.write_default_binding
_write_binding = h.write_binding
_ScriptedHitlResolver = h.ScriptedHitlResolver


def _typed_or_plain(node, value: str):
    """Return ``value`` the way the runner would deliver it for ``node``.

    REQ-PIPELINE-034 AC-010: a script node referenced downstream via
    ``${nodes.<id>.output}`` declares ``outputs.output: "stdout"``, so the
    engine expects its captured output as the JSON payload for that key. A
    node with no declared schema still returns the plain text.
    """
    if node.output_schema:
        return json.dumps({"output": value})
    return value


def _schema_aware_execute(default_output: str = "ok"):
    """Build an ``execute_node`` ``side_effect`` for tests that patch it with
    a single fixed return value.

    REQ-PIPELINE-034 AC-010: a script node referenced
    downstream via ``${nodes.<id>.output}`` must declare an ``outputs:``
    schema, so the engine's typed-output validation expects the captured
    output to be a JSON payload for that key. Nodes with no declared schema
    are unaffected and still return the plain ``default_output`` text.
    """

    def _execute(node, *args, **kwargs):
        if node.output_schema:
            return json.dumps({"output": default_output}), None
        return default_output, None

    return _execute


# ---------------------------------------------------------------------------
# TC-001: Pipeline YAML uses a 'nodes' map (AC-001)
# ---------------------------------------------------------------------------


class TestLoadPipelineConfig:
    def test_parses_dag_pipeline_with_nodes_map(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyze": {
                        "type": "agent",
                        "contract": "acme.review",
                        "model": "sonnet",
                        "context": "fresh",
                        "additional_context": "Analyze the PR",
                    },
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "model": "haiku",
                        "additional_context": "Are there issues?",
                        "input": {"upstream_output": "${nodes.analyze.output}"},
                    },
                    "fix": {
                        "type": "agent",
                        "contract": "acme.implement",
                        "input": {"upstream_output": "${nodes.check.yes}"},
                    },
                    "done": {
                        "type": "script",
                        "script": "scripts/done.sh",
                        "input": {"upstream_output": "${nodes.check.no}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.id == "test-pipeline"
        # REQ-PIPELINE-039: ``ai_tool`` is populated only by binding
        # resolution at startup; ``load_pipeline_config`` leaves it empty.
        assert config.ai_tool == ""
        assert len(config.nodes) == 4
        ids = [n.id for n in config.nodes]
        assert set(ids) == {"analyze", "check", "fix", "done"}
        analyze = next(n for n in config.nodes if n.id == "analyze")
        assert analyze.type == NodeType.AGENT
        # REQ-PIPELINE-039: workflow/logic nodes declare ``contract:``.
        # ``skill`` is populated only by binding resolution at startup.
        assert analyze.contract == "acme.review"
        assert analyze.skill is None
        assert analyze.input_map == {}
        check = next(n for n in config.nodes if n.id == "check")
        assert check.type == NodeType.AGENT_ROUTER
        assert check.input_map == {"upstream_output": "${nodes.analyze.output}"}
        fix = next(n for n in config.nodes if n.id == "fix")
        assert fix.input_map == {"upstream_output": "${nodes.check.yes}"}

    def test_legacy_list_form_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            {
                "pipeline": {
                    "id": "x",
                    "nodes": [{"id": "a", "type": "script", "script": "x.sh"}],
                }
            },
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "mapping" in str(exc_info.value)
        assert "REQ-PIPELINE-005" in str(exc_info.value)

    def test_legacy_stages_key_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            {"pipeline": {"id": "x", "stages": ["a"]}},
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "stages" in str(exc_info.value)

    def test_core_node_types_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "agent",
                        "contract": "s.review",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                    "c": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "q?",
                        "input": {"upstream_output": "${nodes.b.output}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        types = {n.id: n.type for n in config.nodes}
        assert types == {
            "a": NodeType.SCRIPT,
            "b": NodeType.AGENT,
            "c": NodeType.AGENT_ROUTER,
        }

    def test_context_defaults_to_fresh(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "x.sh"}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].context == ContextMode.FRESH

    def test_shared_context_mode_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "context": "shared",
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].context == ContextMode.SHARED

    def test_base_session_omitted_defaults_to_none(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "context": "shared",
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].base_session is None

    def test_base_session_predecessor_literal_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "context": "shared",
                        "base_session": "predecessor",
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].base_session == "predecessor"

    def test_base_session_node_id_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "context": "shared",
                        "base_session": "earlier_agent",
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].base_session == "earlier_agent"

    def test_base_session_non_string_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "context": "shared",
                        "base_session": 42,
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "node 'step'" in str(exc_info.value)
        assert "base_session" in str(exc_info.value)

    def test_base_session_empty_string_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "context": "shared",
                        "base_session": "   ",
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "node 'step'" in str(exc_info.value)
        assert "base_session" in str(exc_info.value)

    def test_base_session_on_fresh_node_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "base_session": "predecessor",
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "node 'step'" in str(exc_info.value)
        assert "base_session" in str(exc_info.value)
        assert "shared" in str(exc_info.value)

    def test_base_session_on_pipeline_node_parsed(self, tmp_path):
        """REQ-PIPELINE-079 AC-001: a 'pipeline' node may carry 'base_session'
        even though it has no 'context' mode of its own."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "my-sub",
                        "base_session": "earlier_agent",
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].base_session == "earlier_agent"

    def test_base_session_inputs_reference_form_parsed(self, tmp_path):
        """REQ-PIPELINE-079 Design Decision 3: the callee-side 'inputs.<name>'
        form is accepted on a shared-context node like any other base_session
        string; node-id resolution is deferred to startup validation."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "agent",
                        "contract": "s.impl",
                        "context": "shared",
                        "base_session": "inputs.parent_session",
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].base_session == "inputs.parent_session"

    def test_confidence_threshold_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"a": {"type": "script", "script": "x.sh"}},
                confidence_threshold="MEDIUM",
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.confidence_threshold == "MEDIUM"

    def test_empty_nodes_map_is_valid(self, tmp_path):
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline({}))

        config = load_pipeline_config(pipeline_path)

        assert config.nodes == []

    def test_missing_pipeline_key_raises(self, tmp_path):
        pipeline_path = _write_pipeline(tmp_path, {"ai_tool": "claude", "nodes": {}})

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "pipeline" in str(exc_info.value)

    def test_pipeline_level_ai_tool_rejected(self, tmp_path):
        # REQ-PIPELINE-039 AC-009: pipeline-level ``ai_tool:`` is removed
        # from the YAML format; declaring it raises a startup error.
        pipeline_path = _write_pipeline(
            tmp_path,
            {"pipeline": {"id": "x", "ai_tool": "claude", "nodes": {}}},
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "ai_tool" in str(exc_info.value)

    def test_workflow_type_rejected_with_agent_message(self, tmp_path):
        # AC-001: type: workflow is rejected at registration with error message
        # "type: workflow was renamed to type: agent"
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"analyze": {"type": "workflow", "contract": "test"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        error_text = str(exc_info.value)
        assert "type: workflow was renamed to type: agent" in error_text
        assert "analyze" in error_text

    def test_missing_id_raises(self, tmp_path):
        pipeline_path = _write_pipeline(tmp_path, {"pipeline": {"nodes": {}}})

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "id" in str(exc_info.value)

    def test_missing_nodes_key_raises(self, tmp_path):
        pipeline_path = _write_pipeline(tmp_path, {"pipeline": {"id": "x"}})

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "nodes" in str(exc_info.value)

    def test_node_with_invalid_type_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"x": {"type": "unknown_type"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "unknown_type" in str(exc_info.value)

    def test_node_without_type_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"x": {"script": "s.sh"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "type" in str(exc_info.value)

    # REQ-PIPELINE-016 AC-001: user_invocable flag parsing and default
    def test_user_invocable_defaults_to_true_when_absent(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"x": {"type": "script", "script": "s.sh"}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.user_invocable is True

    def test_user_invocable_explicit_true_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"x": {"type": "script", "script": "s.sh"}},
                user_invocable=True,
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.user_invocable is True

    def test_user_invocable_explicit_false_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"x": {"type": "script", "script": "s.sh"}},
                user_invocable=False,
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.user_invocable is False

    def test_user_invocable_string_value_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"x": {"type": "script", "script": "s.sh"}},
                user_invocable="yes",
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        message = str(exc_info.value)
        assert "user_invocable" in message
        assert "boolean" in message

    # REQ-CLI-035 (DEV-001): a pipeline may decline the worktree occupancy lock
    def test_worktree_lock_defaults_to_true_when_absent(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"x": {"type": "script", "script": "s.sh"}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.worktree_lock is True

    def test_worktree_lock_explicit_false_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"x": {"type": "script", "script": "s.sh"}},
                worktree_lock=False,
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.worktree_lock is False

    def test_worktree_lock_string_value_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"x": {"type": "script", "script": "s.sh"}},
                worktree_lock="no",
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        message = str(exc_info.value)
        assert "worktree_lock" in message
        assert "boolean" in message

    def test_user_invocable_integer_value_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"x": {"type": "script", "script": "s.sh"}},
                user_invocable=1,
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        message = str(exc_info.value)
        assert "user_invocable" in message
        assert "boolean" in message


# ---------------------------------------------------------------------------
# TC-002: input field supports map form and absence (AC-002)
# ---------------------------------------------------------------------------


class TestInputRefParsing:
    def test_absent_input_is_entry_node(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "x.sh"}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].input_map == {}

    def test_upstream_reference_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)
        b = next(n for n in config.nodes if n.id == "b")
        assert b.input_map == {"upstream_output": "${nodes.a.output}"}

    def test_null_input_treated_as_absent(self, tmp_path):
        # In the new model, `input: null` is equivalent to omitting the key:
        # the node has no upstream dependency and is treated as an entry node.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "x.sh", "input": None}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].input_map == {}

    def test_string_input_rejected(self, tmp_path):
        # The string form 'input: node.channel' is no longer accepted for
        # non-HITL nodes; only the map form is valid.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "x.sh", "input": "a.output"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "mapping" in str(exc_info.value)

    def test_list_input_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "x.sh", "input": []}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "input" in str(exc_info.value)


# ---------------------------------------------------------------------------
# TC-005/TC-007: Startup fail-fast validation (AC-005, AC-007)
# ---------------------------------------------------------------------------


class TestValidatePipelineStartup:
    def test_valid_pipeline_returns_config(self, tmp_path):
        _write_contract(tmp_path, "acme.review")
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"acme.review": "acme.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyze": {
                        "type": "agent",
                        "contract": "acme.review",
                        "model": "sonnet",
                    },
                    "done": {
                        "type": "script",
                        "script": "exit 0",
                        "input": {"upstream_output": "${nodes.analyze.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert isinstance(config, PipelineConfig)
        assert config.id == "test-pipeline"

    def test_workflow_node_missing_contract_raises(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "contract" in str(exc_info.value)

    def test_script_node_missing_script_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "script" in str(exc_info.value)

    def test_logic_node_missing_additional_context_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"check": {"type": "agent_router", "contract": "test-contract"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "additional_context" in str(exc_info.value)

    def test_agent_node_missing_declared_input_binding_raises(self, tmp_path):
        # REQ-PIPELINE-070 AC-002: a contract with a non-empty declared
        # ``input`` name requires the node's input map to supply a value
        # under that exact key. This node's input map uses a different key
        # ('wrong_key' instead of the contract's declared 'text'), so
        # startup must refuse it and name the node, the contract, and the
        # expected parameter.
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "review.json").write_text(
            json.dumps(
                {
                    "name": "review",
                    "input": "text",
                    "output": {"review": {"type": "string"}},
                }
            )
        )
        # Satisfy the workflow-directory existence check for the resolved skill
        # so the only startup error raised is the declared-input-binding one.
        (tmp_path / ".artalized" / "nodes" / "review").mkdir(parents=True, exist_ok=True)
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"review": "review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "review",
                        "model": "sonnet",
                        "input": {"wrong_key": "seed"},
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "analyse" in message
        assert "review" in message
        assert "text" in message

    def test_unknown_upstream_ref_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.ghost.output}"},
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "ghost" in str(exc_info.value)

    def test_non_logic_upstream_with_nonstandard_channel_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "x"},
                    "b": {
                        "type": "script",
                        "script": "y",
                        "input": {"upstream_output": "${nodes.a.custom}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "channel" in str(exc_info.value)
        assert "custom" in str(exc_info.value)

    def test_all_validation_errors_reported_together(self, tmp_path):
        # Both nodes fail the same validation phase (startup type-field check)
        # so both errors are collected and reported in one PipelineStartupError.
        # Using two script nodes with missing `script:` fields keeps the test
        # independent of contract/prompt validation timing.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script"},  # missing script field
                    "b": {"type": "script"},  # missing script field
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        error = str(exc_info.value)
        assert "node 'a'" in error
        assert "node 'b'" in error

    def test_cycle_detected_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {
                        "type": "script",
                        "script": "x.sh",
                        "input": {"upstream_output": "${nodes.b.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "b": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"upstream_output": "${nodes.a.output}"},
                        "outputs": {"output": "stdout"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "cycle" in str(exc_info.value).lower()

    def test_unmapped_model_name_raises(self, tmp_path):
        _write_contract(tmp_path, "s.review")
        _write_model_mapping(tmp_path, {"sonnet": "claude-sonnet-5-5"})
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {
                        "type": "agent",
                        "contract": "s.review",
                        "model": "gpt4",
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        # AC-001: unknown alias rejected with the standard error envelope
        # (field=model) and the offending node named by id.
        message = str(exc_info.value)
        assert "gpt4" in message
        assert "field=model" in message
        assert "node 'a'" in message

    def test_model_with_absent_mapping_file_resolves_platform_defaults(self, tmp_path):
        # REQ-PLATFORM-075 AC 1: no project mapping file is needed; each tier
        # resolves to the platform default.
        _write_contract(tmp_path, "s.review")
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review", "model": "sonnet"}}),
        )

        validate_pipeline_startup(tmp_path, pipeline_path)

        mapping = load_model_mapping(tmp_path)
        assert {tier: mapping[tier] for tier in ("haiku", "sonnet", "opus")} == dict(
            DEFAULT_MODEL_IDS
        )

    def test_unknown_model_with_absent_mapping_file_raises(self, tmp_path):
        _write_contract(tmp_path, "s.review")
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review", "model": "gpt-x"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "gpt-x" in message
        assert "field=model" in message
        assert "node 'a'" in message
        assert "platform" in message

    def test_missing_workflow_directory_raises(self, tmp_path):
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "s.review" in str(exc_info.value)

    def test_stray_workflow_md_rejected_with_agent_message(self, tmp_path):
        # AC-002: encountering workflow.md in a node directory raises error
        # "workflow.md was renamed to agent.md"
        node_dir = tmp_path / ".artalized" / "nodes" / "s.review"
        node_dir.mkdir(parents=True)
        (node_dir / "workflow.md").write_text("# stray file")
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        error_text = str(exc_info.value)
        assert "workflow.md was renamed to agent.md" in error_text

    def test_workflow_node_valid_with_directory_only(self, tmp_path):
        workflow_dir = tmp_path / ".artalized" / "nodes" / "my.workflow"
        workflow_dir.mkdir(parents=True)
        _write_default_binding(tmp_path, {"my.workflow": "my.workflow"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "my.workflow"}}),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.nodes[0].skill == "my.workflow"

    def test_valid_pipeline_with_model_mapping(self, tmp_path):
        _write_contract(tmp_path, "s.review")
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review", "model": "haiku"}}),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.nodes[0].model == "haiku"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-077: a contract-plus-binding-resolved node's bundle node.yaml
# must not declare model/context -- only a 'prefab:' node reads bundle
# execution fields, so a contract-bound node's bundle declaring one would be
# silently ignored.
# ---------------------------------------------------------------------------


class TestBundleExecutionFieldsRefused:
    def test_bundle_model_declaration_refused_for_contract_node(self, tmp_path):
        _write_contract(tmp_path, "s.review")
        (tmp_path / ".artalized" / "nodes" / "s.review" / "node.yaml").write_text(
            yaml.dump({"type": "agent", "model": "sonnet"})
        )
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "node 'a'" in message
        assert "model" in message
        assert "contract" in message
        assert "binding" in message

    def test_bundle_context_declaration_refused_for_contract_node(self, tmp_path):
        _write_contract(tmp_path, "s.review")
        (tmp_path / ".artalized" / "nodes" / "s.review" / "node.yaml").write_text(
            yaml.dump({"type": "agent", "context": "shared"})
        )
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "node 'a'" in message
        assert "context" in message
        assert "contract" in message
        assert "binding" in message

    def test_bundle_declaring_only_type_validates_clean(self, tmp_path):
        _write_contract(tmp_path, "s.review")
        (tmp_path / ".artalized" / "nodes" / "s.review" / "node.yaml").write_text(
            yaml.dump({"type": "agent"})
        )
        _write_model_mapping(tmp_path)
        _write_default_binding(tmp_path, {"s.review": "s.review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "agent", "contract": "s.review"}}),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.nodes[0].skill == "s.review"

    def test_prefab_node_bundle_model_still_honored_and_clean(self, tmp_path):
        # A 'prefab:' node merges its bundle's fields directly onto the
        # pipeline node before parsing (`resolve_prefab_node`), so `model`
        # lands on `node.model` itself rather than on an unread bundle --
        # this is the honored path the refusal above must not touch. The
        # prefab node never carries a `contract:` of its own here, so it
        # never becomes a `_contract_nodes` match and `node.skill` stays
        # unset -- exactly why the new validator's `node.contract`/
        # `node.skill` guard leaves it alone.
        _write_model_mapping(tmp_path)
        node_dir = tmp_path / ".artalized" / "packs" / "mypak" / "nodes" / "build"
        node_dir.mkdir(parents=True, exist_ok=True)
        (node_dir / "node.yaml").write_text(
            yaml.dump({"type": "agent", "model": "sonnet", "prompt": "do the build"})
        )
        _write_default_binding(tmp_path, {}, ai_tool="claude")
        pipeline_path = _write_pipeline(
            tmp_path,
            {
                "pipeline": {
                    "id": "test-pipeline",
                    "nodes": {
                        "run": {"prefab": "mypak:build"},
                    },
                }
            },
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        node = config.nodes[0]
        assert node.model == "sonnet"
        assert node.contract is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-053: Typed input contracts with startup cross-node
# type-compatibility validation
# ---------------------------------------------------------------------------


def _write_typed_contract(tmp_path, name: str, input_schema: dict) -> None:
    """Write a `.artalized/contracts/<name>.json` with a typed 'input' block,
    plus the empty node bundle directory `_validate_node_agent_dir` requires
    for the default (non-mock) `ai_tool`.
    """
    contracts_dir = tmp_path / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{name}.json").write_text(
        json.dumps({"name": name, "input": input_schema, "output": {}})
    )
    (tmp_path / ".artalized" / "nodes" / name).mkdir(parents=True, exist_ok=True)


class TestInputTypeCompatibilityValidation:
    def test_compatible_edge_accepted(self, tmp_path):
        # AC-002/AC-003: a producer 'string' output feeding a consumer
        # 'string' input is an identical-type pairing — accepted.
        _write_typed_contract(tmp_path, "consume", {"result": {"type": "string"}})
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"result": {"type": "string"}},
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        "input": {"result": "${nodes.produce.result}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"

    def test_enum_output_feeds_string_input(self, tmp_path):
        # AC-003: an 'enum' output feeding a 'string' input is explicitly
        # allowed (enum is a subtype of string in this compatibility rule).
        _write_typed_contract(tmp_path, "consume", {"decision": {"type": "string"}})
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {
                            "decision": {
                                "type": "enum",
                                "values": ["approve", "reject"],
                            }
                        },
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        "input": {"decision": "${nodes.produce.decision}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"

    def test_incompatible_edge_rejected(self, tmp_path):
        # AC-002/AC-003: a producer 'list' output feeding a consumer scalar
        # ('string') input is rejected at registration with a located error.
        _write_typed_contract(tmp_path, "consume", {"result": {"type": "string"}})
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"result": {"type": "list"}},
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        "input": {"result": "${nodes.produce.result}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "consume" in message
        assert "'list'" in message
        assert "'string'" in message
        assert "incompatible" in message

    def test_untyped_producer_channel_is_skipped(self, tmp_path):
        # AC-004: the producer declares no typed outputs at all (the implicit
        # opaque 'output' channel) — the edge is skipped, not failed, even
        # though the consumer's contract input is typed.
        _write_typed_contract(tmp_path, "consume", {"upstream_output": {"type": "string"}})
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"output": "stdout"},
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        "input": {"upstream_output": "${nodes.produce.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"

    def test_legacy_bare_string_consumer_input_is_skipped(self, tmp_path):
        # AC-001/AC-004: a contract using the legacy bare-string 'input' form
        # declares no type at all, so no compatibility check runs even though
        # the producer output is typed and would otherwise be incompatible.
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "consume.json").write_text(
            json.dumps({"name": "consume", "input": "result", "output": {}})
        )
        (tmp_path / ".artalized" / "nodes" / "consume").mkdir(parents=True, exist_ok=True)
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        # A 'list' output would be incompatible with a typed
                        # 'string' input, but the consumer's input is legacy
                        # (untyped), so the check never compares types.
                        "outputs": {"result": {"type": "list"}},
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        "input": {"result": "${nodes.produce.result}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"

    def test_typed_input_schema_requires_every_declared_key(self, tmp_path):
        # REQ-PIPELINE-070 generalized to a multi-key typed input schema: every
        # declared key is required in the node's input map, not just one.
        _write_typed_contract(
            tmp_path,
            "consume",
            {
                "result": {"type": "string"},
                "priority": {"type": "number"},
            },
        )
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"result": {"type": "string"}},
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        # 'priority' is declared by the contract but missing here.
                        "input": {"result": "${nodes.produce.result}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "consume" in message
        assert "priority" in message

    def test_typed_input_schema_skips_non_required_key(self, tmp_path):
        # bug-001: a declared input key with 'required: False' imposes no
        # wiring requirement -- startup must accept a node whose input map
        # omits that key, mirroring how validate_outputs skips a
        # non-required missing output key.
        _write_typed_contract(
            tmp_path,
            "consume",
            {
                "result": {"type": "string"},
                "priority": {"type": "number", "required": False},
            },
        )
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"result": {"type": "string"}},
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        # 'priority' is declared 'required: False' by the
                        # contract and deliberately omitted here.
                        "input": {"result": "${nodes.produce.result}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"

    def test_partial_template_expression_is_skipped(self, tmp_path):
        # A consumer input value that is not a pure single ${nodes.*} token
        # (embedded in a larger string) always resolves to a string at
        # runtime regardless of the producer's declared type, so no static
        # type claim is checked -- even a 'list' producer is skipped here.
        _write_typed_contract(tmp_path, "consume", {"result": {"type": "string"}})
        _write_default_binding(tmp_path, {"consume": "consume"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"result": {"type": "list"}},
                    },
                    "consume": {
                        "type": "agent",
                        "contract": "consume",
                        "input": {"result": "prefix: ${nodes.produce.result}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-023: Unique node ID validation
# ---------------------------------------------------------------------------


class TestUniqueNodeIds:
    def test_unique_node_ids_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "alpha": {
                        "type": "script",
                        "script": "a.sh",
                        "outputs": {"output": "stdout"},
                    },
                    "beta": {
                        "type": "script",
                        "script": "b.sh",
                        "input": {"x": "${nodes.alpha.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert len(config.nodes) == 2
        assert {n.id for n in config.nodes} == {"alpha", "beta"}

    def test_duplicate_node_id_reports_field_and_positions(self):
        config = PipelineConfig(
            id="test-pipeline",
            ai_tool="claude",
            nodes=[
                PipelineNode(id="analyze", type=NodeType.SCRIPT, script="a.sh"),
                PipelineNode(id="check", type=NodeType.SCRIPT, script="b.sh"),
                PipelineNode(id="analyze", type=NodeType.SCRIPT, script="c.sh"),
            ],
        )
        errors: list[str] = []

        _validate_unique_node_ids(config, errors)

        assert len(errors) == 1
        assert "analyze" in errors[0]
        assert "field=id" in errors[0]
        assert "0" in errors[0]
        assert "2" in errors[0]

    def test_duplicate_node_id_surfaces_before_downstream_errors(self):
        # Config with duplicate IDs AND an invalid edge ref — only the
        # duplicate error should appear (no cascading ghost-node error).
        config = PipelineConfig(
            id="test-pipeline",
            ai_tool="claude",
            nodes=[
                PipelineNode(id="step", type=NodeType.SCRIPT, script="a.sh"),
                PipelineNode(
                    id="step",
                    type=NodeType.SCRIPT,
                    script="b.sh",
                    input_map={"x": "${nodes.ghost.output}"},
                ),
            ],
        )
        errors: list[str] = []

        _validate_unique_node_ids(config, errors)

        assert len(errors) == 1
        assert "step" in errors[0]
        assert "field=id" in errors[0]
        assert "ghost" not in errors[0]

    def test_node_ids_are_case_sensitive(self):
        config = PipelineConfig(
            id="test-pipeline",
            ai_tool="claude",
            nodes=[
                PipelineNode(id="foo", type=NodeType.SCRIPT, script="a.sh"),
                PipelineNode(id="Foo", type=NodeType.SCRIPT, script="b.sh"),
            ],
        )
        errors: list[str] = []

        _validate_unique_node_ids(config, errors)

        assert errors == []


# ---------------------------------------------------------------------------
# TC-004: Parallel identification (AC-004)
# ---------------------------------------------------------------------------


class TestParallelIdentification:
    def test_independent_consumers_share_level(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "x", "outputs": {"output": "stdout"}},
                    "b1": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                    "b2": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.parallel_levels[0] == ["a"]
        assert config.parallel_levels[1] == ["b1", "b2"]

    def test_linear_chain_has_single_node_per_level(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "x", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.a.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "c": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.b.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.parallel_levels == [["a"], ["b"], ["c"]]

    def test_converge_from_two_branches_of_same_logic_node_completes_levels(self, tmp_path):
        """Companion to TestTopologicalOrder's same-producer-converge case:
        _compute_parallel_levels duplicates the same in-degree computation
        and must not under-report levels for the identical DAG shape.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "q?",
                    },
                    "sync": {
                        "type": "merge",
                        "converge": ["gate.yes", "gate.no"],
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.parallel_levels == [["gate"], ["sync"]]


# ---------------------------------------------------------------------------
# TC-003: Execution order follows DAG, not declaration (AC-003)
# Topological order (supports DAG traversal for execution)
# ---------------------------------------------------------------------------


class TestTopologicalOrder:
    def test_linear_chain_ordered_correctly(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "x", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.a.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "c": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.b.output}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)
        order = topological_order(config)

        assert [n.id for n in order] == ["a", "b", "c"]

    def test_declaration_order_does_not_dictate_execution_order(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "b": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                    "a": {"type": "script", "script": "x", "outputs": {"output": "stdout"}},
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)
        order = topological_order(config)

        assert [n.id for n in order] == ["a", "b"]

    def test_branching_pipeline_entry_nodes_come_first(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "q?",
                    },
                    "left": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.entry.y}"},
                    },
                    "right": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.entry.n}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)
        order = topological_order(config)

        assert order[0].id == "entry"
        assert {order[1].id, order[2].id} == {"left", "right"}

    def test_single_node_pipeline(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"only": {"type": "script", "script": "x"}}),
        )

        config = load_pipeline_config(pipeline_path)
        order = topological_order(config)

        assert len(order) == 1
        assert order[0].id == "only"

    def test_empty_pipeline_returns_empty_list(self, tmp_path):
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline({}))

        config = load_pipeline_config(pipeline_path)
        order = topological_order(config)

        assert order == []

    def test_cycle_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.b.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "b": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.a.output}"},
                        "outputs": {"output": "stdout"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        with pytest.raises(PipelineStartupError) as exc_info:
            topological_order(config)

        assert "cycle" in str(exc_info.value).lower()

    def test_converge_from_two_branches_of_same_logic_node_is_not_a_false_cycle(self, tmp_path):
        """A merge converging directly on two branches of ONE upstream logic
        node (no intermediate node -- the pattern branch_keys_for_agent_router_node's
        own docstring documents, e.g. the shipped git pipelines' approval
        'auto' branch) must not be misreported as a cycle: _build_adjacency
        de-duplicates same-producer edges to one, so in-degree must count
        distinct upstream producers too, not one increment per converge
        entry.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "q?",
                    },
                    "sync": {
                        "type": "merge",
                        "converge": ["gate.yes", "gate.no"],
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)
        order = topological_order(config)

        assert [n.id for n in order] == ["gate", "sync"]


# ---------------------------------------------------------------------------
# Branch key derivation
# ---------------------------------------------------------------------------


class TestBranchKeyDerivation:
    def test_branch_keys_collected_from_consumers(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "q?",
                    },
                    "yes_path": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.check.yes}"},
                    },
                    "no_path": {
                        "type": "script",
                        "script": "x",
                        "input": {"upstream_output": "${nodes.check.no}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)
        keys = branch_keys_for_agent_router_node(config, "check")

        assert set(keys) == {"yes", "no"}

    def test_branch_keys_empty_when_no_consumers(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "q?",
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert branch_keys_for_agent_router_node(config, "check") == []


# ---------------------------------------------------------------------------
# Schedule config parsing
# ---------------------------------------------------------------------------


class TestScheduleConfigParsing:
    def test_pipeline_with_schedule_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                schedule={"cron": "0 2 * * *"},
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.schedule is not None
        assert config.schedule.cron == "0 2 * * *"

    def test_pipeline_without_schedule_is_none(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.schedule is None

    def test_schedule_with_empty_cron_is_refused(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                schedule={"cron": ""},
            ),
        )

        with pytest.raises(PipelineStartupError, match="schedule.cron"):
            load_pipeline_config(pipeline_path)

    def test_schedule_with_whitespace_only_cron_is_refused(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                schedule={"cron": "   "},
            ),
        )

        with pytest.raises(PipelineStartupError, match="schedule.cron"):
            load_pipeline_config(pipeline_path)


class TestWatchdogConfigParsing:
    """REQ-PIPELINE-060 AC-001: the pipeline-level `watchdog:` block parses
    into `WatchdogConfig`, mirroring `schedule:`'s parsing shape.
    """

    def test_pipeline_with_watchdog_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill", "enabled": True},
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.watchdog is not None
        assert config.watchdog.skill == "recovery-skill"
        assert config.watchdog.enabled is True

    def test_pipeline_without_watchdog_is_none(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.watchdog is None

    def test_watchdog_enabled_defaults_true(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.watchdog.enabled is True

    def test_watchdog_enabled_false_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill", "enabled": False},
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.watchdog.enabled is False

    def test_watchdog_max_attempts_defaults_to_one(self, tmp_path):
        """REQ-PIPELINE-063 AC-001: an omitted `max_attempts` defaults to the
        REQ-PIPELINE-060 baseline (one fixed recovery cycle)."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.watchdog.max_attempts == 1

    def test_watchdog_max_budget_defaults_to_none(self, tmp_path):
        """REQ-PIPELINE-063 AC-001: an omitted `max_budget` defaults to
        unlimited (the subscription-model profile)."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.watchdog.max_budget is None

    def test_watchdog_max_attempts_and_max_budget_parsed(self, tmp_path):
        """REQ-PIPELINE-063 AC-001: the API-metered profile -- explicit
        `max_attempts` and a token-denominated `max_budget`."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={
                    "skill": "recovery-skill",
                    "max_attempts": 3,
                    "max_budget": 5000,
                },
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.watchdog.max_attempts == 3
        assert config.watchdog.max_budget == 5000


class TestWatchdogStartupValidation:
    """REQ-PIPELINE-060 AC-001: the `watchdog:` block validates at startup --
    unlike `schedule:`, whose cron syntax is only checked at server-side
    registration -- so a bad recovery-skill binding fails fast.
    """

    def test_missing_skill_fails_startup(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"enabled": True},
            ),
        )

        with pytest.raises(PipelineStartupError, match="watchdog"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_unresolvable_skill_fails_startup(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "does-not-exist"},
            ),
        )

        with pytest.raises(PipelineStartupError, match="watchdog"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_valid_watchdog_skill_passes_startup(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.watchdog.skill == "recovery-skill"

    def test_script_only_pipeline_with_watchdog_resolves_binding(self, tmp_path):
        """A script/start-only pipeline still resolves its `ai_tool` when an
        enabled watchdog is declared.

        The watchdog's synthetic recovery node is an `agent` node built only
        at runtime on a node failure -- it never appears in `config.nodes`
        for `_pipeline_requires_binding`'s static scan to see. Without this,
        a script-only pipeline's `ai_tool` would stay unresolved and the
        recovery invocation would try to launch a real AI tool CLI instead
        of the bound (here, mock) one.
        """
        _write_binding(
            tmp_path, "test-pipeline", "mock", resolve={}, ai_tool="artalized-mock-agent"
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                binding_profile="mock",
                watchdog={"skill": "mock:recovery"},
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.ai_tool == "artalized-mock-agent"

    @pytest.mark.parametrize("bad_max_attempts", [0, -1, "two", True, 1.5])
    def test_invalid_max_attempts_fails_startup(self, tmp_path, bad_max_attempts):
        """REQ-PIPELINE-063 AC-004: a malformed `max_attempts` is a startup
        configuration error, not a runtime failure. `True` is rejected even
        though `bool` is an `int` subclass in Python."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill", "max_attempts": bad_max_attempts},
            ),
        )

        with pytest.raises(PipelineStartupError, match="max_attempts"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    @pytest.mark.parametrize("bad_max_budget", [0, -1, "many", True, 1.5])
    def test_invalid_max_budget_fails_startup(self, tmp_path, bad_max_budget):
        """REQ-PIPELINE-063 AC-004: a malformed `max_budget` is a startup
        configuration error."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill", "max_budget": bad_max_budget},
            ),
        )

        with pytest.raises(PipelineStartupError, match="max_budget"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_null_max_budget_passes_startup(self, tmp_path):
        """`max_budget: null` (explicit unlimited) is valid, distinct from an
        invalid non-positive number."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill", "max_budget": None},
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.watchdog.max_budget is None

    def test_valid_max_attempts_and_max_budget_pass_startup(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={
                    "skill": "recovery-skill",
                    "max_attempts": 2,
                    "max_budget": 5000,
                },
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.watchdog.max_attempts == 2
        assert config.watchdog.max_budget == 5000


class TestWatchdogStateRecordedOnTheRun:
    """REQ-CLI-035 AC-004: the engine records, once per run, whether the run's
    watchdog is enabled and active so a client can tell "inactive" from "none"."""

    _GENERATED_PROVENANCE = {
        "generator": "tools/generate_pipeline_from_manifest.py",
        "sources": ["acme:fragments/fixture"],
        "backport_handler": "acme-ops:backport",
    }

    def _run(self, tmp_path, pipeline: dict) -> dict | None:
        pipeline_path = _write_pipeline(tmp_path, pipeline)
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("test-pipeline", "main")
        run = identity_store.create_run(
            pipeline_id="test-pipeline",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )
        raw = identity_store.get_run(run["id"])["watchdog_state"]
        return json.loads(raw) if raw is not None else None

    def test_a_declared_active_watchdog_is_recorded_active(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        state = self._run(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )

        assert state == {"enabled": True, "active": True, "inactive_reason": None}

    def test_a_disabled_watchdog_is_recorded_inactive_as_disabled(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        state = self._run(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"skill": "recovery-skill", "enabled": False},
            ),
        )

        assert state == {"enabled": False, "active": False, "inactive_reason": "disabled"}

    def test_a_watchdog_whose_repair_pack_is_absent_is_recorded_pack_absent(self, tmp_path):
        state = self._run(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                watchdog={"pipeline": "acme-ops:node-repair"},
                provenance=self._GENERATED_PROVENANCE,
            ),
        )

        assert state == {"enabled": True, "active": False, "inactive_reason": "pack_absent"}

    def test_a_pipeline_with_no_watchdog_block_leaves_the_state_null(self, tmp_path):
        state = self._run(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )

        assert state is None


class TestAgentWatchdogRecovery:
    """REQ-PIPELINE-060 AC-002/AC-003/AC-004/AC-005: runtime recovery behavior.

    `execute_node` is patched at the `engine` module level with a
    `side_effect` callable that distinguishes the failed node's own
    invocation from the Agent Watchdog's synthetic recovery invocation by
    node id -- the recovery node's id is always
    ``f"{storage_key}__agent_watchdog_recovery"`` (see
    `ids.watchdog_recovery_node_id`). This mirrors
    `test_node_failure_records_incident`'s patching style while adding the
    recovery-node branch.
    """

    _RECOVERY_SUFFIX = "__agent_watchdog_recovery"

    def _signal_confidence(
        self, tmp_path: Path, run_id: str, recovery_node_id: str, score: float
    ) -> None:
        """Write the confidence JSON file the way the real MCP
        `signal_confidence` tool would, so `_read_watchdog_confidence` reads
        real data back rather than a test-only shortcut.
        """
        confidence_dir = tmp_path / ".artalized" / "runs" / run_id / "confidence"
        confidence_dir.mkdir(parents=True, exist_ok=True)
        (confidence_dir / f"{recovery_node_id}.json").write_text(
            json.dumps({"node_id": recovery_node_id, "score": score, "reasoning": "ok"})
        )

    def test_watchdog_recovers_node_when_confidence_passes(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-ok")
        recovery_node_id = f"step{self._RECOVERY_SUFFIX}"

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                self._signal_confidence(tmp_path, "pipe-watchdog-ok", recovery_node_id, 0.9)
                return ("repaired output", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            result = run_pipeline("pipe-watchdog-ok", pipeline_path, tmp_path, store)

        assert result == "repaired output"
        record = store.get_pipeline("pipe-watchdog-ok")
        assert record["status"] != "failed"
        # AC-005: recovery succeeded, so no watchdog incident is required.
        assert store.list_incidents(run_id="pipe-watchdog-ok") == []

    def test_watchdog_marks_node_run_recovered(self, tmp_path):
        """AC-004: the node_run carries a durable recovered marker."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-marker")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-watchdog-marker", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-watchdog-marker",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        recovery_node_id = f"step{self._RECOVERY_SUFFIX}"

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                self._signal_confidence(tmp_path, run["id"], recovery_node_id, 0.9)
                return ("repaired output", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            run_pipeline(
                "pipe-watchdog-marker",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        node_runs = identity_store.list_node_runs(run["id"])
        node_run = next(nr for nr in node_runs if nr["node_id"] == "step")
        assert node_run["status"] == "completed"
        detail = json.loads(node_run["output_detail"])
        assert detail["recovered_by_watchdog"] is True

    def test_watchdog_marks_node_run_recovered_with_confidence_score(self, tmp_path):
        """bug-001: the confidence score that cleared the recovery gate is
        persisted in output_detail alongside the boolean marker, not
        discarded after the gate check.
        """
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-confidence-persisted")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-watchdog-confidence-persisted", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-watchdog-confidence-persisted",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        recovery_node_id = f"step{self._RECOVERY_SUFFIX}"

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                self._signal_confidence(tmp_path, run["id"], recovery_node_id, 0.87)
                return ("repaired output", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            run_pipeline(
                "pipe-watchdog-confidence-persisted",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        node_runs = identity_store.list_node_runs(run["id"])
        node_run = next(nr for nr in node_runs if nr["node_id"] == "step")
        detail = json.loads(node_run["output_detail"])
        assert detail["watchdog_confidence"] == 0.87

    def _run_with_recovery_outputs(self, tmp_path, pipeline_id, scores, watchdog):
        """Run a failing script node through a skill-bound watchdog; return its node run row.

        ``scores`` maps each recovery attempt number to the confidence it signals, and each
        attempt's final output is ``recovery output <attempt>``.
        """
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}, watchdog=watchdog),
        )
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def side_effect(node, *args, **kwargs):
            for attempt, score in scores.items():
                recovery_node_id = ids.watchdog_recovery_node_id("step", attempt)
                if node.id == recovery_node_id:
                    self._signal_confidence(tmp_path, run["id"], recovery_node_id, score)
                    return (f"recovery output {attempt}", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            try:
                run_pipeline(
                    pipeline_id,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )
            except NodeExecutionError:
                pass
        node_runs = identity_store.list_node_runs(run["id"])
        return next(nr for nr in node_runs if nr["node_id"] == "step")

    def test_skill_recovery_output_is_recorded_apart_from_the_node_output(self, tmp_path):
        """REQ-UI-116 AC-004: a recovered node run keeps the recovery invocation's final output
        in `recovery_outputs`, one entry for the attempt that ran."""
        node_run = self._run_with_recovery_outputs(
            tmp_path, "pipe-recovery-output", {1: 0.9}, {"skill": "recovery-skill"}
        )
        assert node_run["status"] == "completed"
        assert json.loads(node_run["recovery_outputs"]) == [
            {"attempt": 1, "output": "recovery output 1"}
        ]

    def test_skill_recovery_output_is_recorded_for_every_attempt_of_a_failed_node(self, tmp_path):
        """REQ-UI-116 AC-004: a node whose recovery never clears the confidence gate still
        shows each attempt's output, and the node's own output stays unset."""
        node_run = self._run_with_recovery_outputs(
            tmp_path,
            "pipe-recovery-output-failed",
            {1: 0.1, 2: 0.2},
            {"skill": "recovery-skill", "max_attempts": 2},
        )
        assert node_run["status"] == "failed"
        assert node_run["output"] is None
        assert json.loads(node_run["recovery_outputs"]) == [
            {"attempt": 1, "output": "recovery output 1"},
            {"attempt": 2, "output": "recovery output 2"},
        ]

    def test_watchdog_does_not_recover_when_confidence_fails(self, tmp_path):
        """AC-004: a candidate output below the confidence gate is not trusted."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-low-confidence")
        recovery_node_id = f"step{self._RECOVERY_SUFFIX}"

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                self._signal_confidence(
                    tmp_path, "pipe-watchdog-low-confidence", recovery_node_id, 0.1
                )
                return ("unreliable output", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-watchdog-low-confidence", pipeline_path, tmp_path, store)

        record = store.get_pipeline("pipe-watchdog-low-confidence")
        assert record["status"] == "failed"

    def test_watchdog_never_signaled_confidence_does_not_recover(self, tmp_path):
        """No `signal_confidence` call at all is the same as a failed gate."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-no-signal")
        recovery_node_id = f"step{self._RECOVERY_SUFFIX}"

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                return ("no confidence signaled", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-watchdog-no-signal", pipeline_path, tmp_path, store)

        record = store.get_pipeline("pipe-watchdog-no-signal")
        assert record["status"] == "failed"

    def test_failed_recovery_enriches_incident_with_watchdog_diagnosis(self, tmp_path):
        """AC-005: an unrecovered failure's incident records the watchdog's
        diagnosis/action/outcome alongside the plain failure_reason.
        """
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-incident")
        recovery_node_id = f"step{self._RECOVERY_SUFFIX}"

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                return ("unreliable output", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-watchdog-incident", pipeline_path, tmp_path, store)

        incidents = store.list_incidents(run_id="pipe-watchdog-incident")
        assert len(incidents) == 1
        assert incidents[0]["failure_reason"] == "step failed"
        assert "agent watchdog diagnosis" in (incidents[0]["suggested_fix"] or "")
        assert "outcome: failed" in incidents[0]["suggested_fix"]

    def test_recovery_invocation_failure_falls_back_to_terminal_failure(self, tmp_path):
        """The recovery skill's own invocation raising is never retried and
        never recurses into another recovery attempt -- the run fails
        terminally using the original failure, not the recovery error.
        """
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-recovery-crash")

        def side_effect(node, *args, **kwargs):
            raise NodeExecutionError(f"{node.id} failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError, match="^step failed$"):
                run_pipeline("pipe-watchdog-recovery-crash", pipeline_path, tmp_path, store)

        incidents = store.list_incidents(run_id="pipe-watchdog-recovery-crash")
        assert len(incidents) == 1
        assert incidents[0]["failure_reason"] == "step failed"
        assert "recovery invocation raised" in incidents[0]["suggested_fix"]

    def test_watchdog_disabled_flag_skips_recovery_entirely(self, tmp_path):
        """AC-001: `enabled: false` means the bound skill is never invoked."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill", "enabled": False},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-disabled")
        calls: list[str] = []

        def side_effect(node, *args, **kwargs):
            calls.append(node.id)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-watchdog-disabled", pipeline_path, tmp_path, store)

        # Only the failed node's own invocation happened -- no recovery node.
        assert calls == ["step"]

    def test_no_watchdog_configured_behaves_exactly_as_before(self, tmp_path):
        """A pipeline with no `watchdog:` block never attempts recovery."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-no-watchdog")
        calls: list[str] = []

        def side_effect(node, *args, **kwargs):
            calls.append(node.id)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-no-watchdog", pipeline_path, tmp_path, store)

        assert calls == ["step"]


class TestWatchdogMultiAttemptRecovery:
    """REQ-PIPELINE-063 AC-002/AC-003: `max_attempts` bounds a per-node loop
    of recovery cycles (instead of the fixed single cycle REQ-PIPELINE-060
    shipped), and the resulting attempt count is recorded on the incident
    when every attempt is exhausted without recovering.
    """

    def _signal_confidence(
        self, tmp_path: Path, run_id: str, recovery_node_id: str, score: float
    ) -> None:
        confidence_dir = tmp_path / ".artalized" / "runs" / run_id / "confidence"
        confidence_dir.mkdir(parents=True, exist_ok=True)
        (confidence_dir / f"{recovery_node_id}.json").write_text(
            json.dumps({"node_id": recovery_node_id, "score": score, "reasoning": "ok"})
        )

    def test_recovery_succeeds_on_second_attempt(self, tmp_path):
        """A low-confidence first attempt does not fail the node outright --
        the loop tries again, qualifying the second attempt's recovery node
        id (`ids.watchdog_recovery_node_id`) so its own `signal_confidence`
        write cannot be confused with the first attempt's stale file."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill", "max_attempts": 2},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-second-attempt")
        first_id = "step__agent_watchdog_recovery"
        second_id = "step__agent_watchdog_recovery_2"

        def side_effect(node, *args, **kwargs):
            if node.id == first_id:
                self._signal_confidence(tmp_path, "pipe-watchdog-second-attempt", first_id, 0.1)
                return ("unreliable output", None)
            if node.id == second_id:
                self._signal_confidence(tmp_path, "pipe-watchdog-second-attempt", second_id, 0.9)
                return ("repaired on second try", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            result = run_pipeline("pipe-watchdog-second-attempt", pipeline_path, tmp_path, store)

        assert result == "repaired on second try"
        # AC-005: recovery succeeded, so no watchdog incident is required.
        assert store.list_incidents(run_id="pipe-watchdog-second-attempt") == []

    def test_attempts_exhausted_records_attempt_count_in_incident(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill", "max_attempts": 3},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-attempts-exhausted")

        def side_effect(node, *args, **kwargs):
            if "__agent_watchdog_recovery" in node.id:
                return ("still unreliable", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-watchdog-attempts-exhausted", pipeline_path, tmp_path, store)

        incidents = store.list_incidents(run_id="pipe-watchdog-attempts-exhausted")
        assert len(incidents) == 1
        assert incidents[0]["attempts"] == 3
        # No token-usage signal exists anywhere in this codebase today
        # (OQ-002), so budget consumption is always recorded as unmeasured.
        assert incidents[0]["budget_consumed"] is None
        assert "attempts: 3" in incidents[0]["suggested_fix"]
        assert "budget_consumed: unmeasured" in incidents[0]["suggested_fix"]

    def test_default_max_attempts_incident_records_one_attempt(self, tmp_path):
        """The REQ-PIPELINE-060 baseline (`max_attempts` omitted, defaults to
        1) also populates the new incident fields, not only a multi-attempt
        run."""
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watchdog-default-attempts")

        def side_effect(node, *args, **kwargs):
            if "__agent_watchdog_recovery" in node.id:
                return ("unreliable output", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-watchdog-default-attempts", pipeline_path, tmp_path, store)

        incidents = store.list_incidents(run_id="pipe-watchdog-default-attempts")
        assert incidents[0]["attempts"] == 1


class TestWatchdogRunBudgetCap:
    """REQ-PIPELINE-063 AC-002: the run-scoped `max_budget` accumulator,
    exercised directly against `_attempt_agent_watchdog_recovery` (rather
    than through a full `run_pipeline` invocation) because no token-usage
    signal exists anywhere in this codebase to organically produce a
    measured `budget_consumed` -- see the requirement's OQ-002 resolution.
    This is the same boundary `_run_one_watchdog_recovery_cycle` documents
    as the one place a future signal source would plug in.
    """

    def _ctx(self, tmp_path, *, max_attempts, max_budget, run_budget):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "exit 1"}},
                watchdog={
                    "skill": "recovery-skill",
                    "max_attempts": max_attempts,
                    "max_budget": max_budget,
                },
            ),
        )
        config = load_pipeline_config(pipeline_path)
        return _WatchdogInvocationContext(
            config=config,
            workspace_root=tmp_path,
            model_mapping={},
            pipeline_id="pipe-budget-unit-test",
            run_id=None,
            registry=None,
            db_path=None,
            exec_root=None,
            variable_scope=None,
            run_budget=run_budget,
        )

    def test_budget_cap_already_exhausted_skips_every_attempt(self, tmp_path):
        run_budget = _WatchdogRunBudget()
        run_budget.add(5000)
        ctx = self._ctx(tmp_path, max_attempts=3, max_budget=5000, run_budget=run_budget)

        with patch("artalized_pipeline.engine._run_one_watchdog_recovery_cycle") as cycle_mock:
            outcome = _attempt_agent_watchdog_recovery(
                ctx,
                storage_key="step",
                node_type="script",
                failure_reason="exit 1",
                output_detail=None,
            )

        cycle_mock.assert_not_called()
        assert outcome.recovered is False
        assert outcome.attempts_made == 0
        assert "budget cap reached" in outcome.diagnosis

    def test_budget_accumulates_and_caps_a_later_nodes_recovery_in_the_same_run(self, tmp_path):
        """The accumulator is shared run-wide (via `ctx.run_budget`), so one
        node's measured consumption reduces the budget still available to a
        later-failing node in the same run."""
        run_budget = _WatchdogRunBudget()
        ctx = self._ctx(tmp_path, max_attempts=3, max_budget=2500, run_budget=run_budget)

        def fake_cycle(*args, **kwargs):
            return _WatchdogRecoveryOutcome(
                recovered=False,
                budget_consumed=1000,
                diagnosis="mock cycle",
                action="mock",
            )

        with patch(
            "artalized_pipeline.engine._run_one_watchdog_recovery_cycle",
            side_effect=fake_cycle,
        ):
            first_outcome = _attempt_agent_watchdog_recovery(
                ctx,
                storage_key="node-a",
                node_type="script",
                failure_reason="exit 1",
                output_detail=None,
            )

            # attempt 1: 0 < 2500, runs, consumed -> 1000
            # attempt 2: 1000 < 2500, runs, consumed -> 2000
            # attempt 3: 2000 < 2500, runs, consumed -> 3000
            assert first_outcome.attempts_made == 3
            assert first_outcome.budget_consumed == 3000
            assert run_budget.consumed_tokens == 3000

            # A second node's recovery in the SAME run inherits the
            # already-exhausted run-level budget and gets zero attempts.
            second_outcome = _attempt_agent_watchdog_recovery(
                ctx,
                storage_key="node-b",
                node_type="script",
                failure_reason="exit 2",
                output_detail=None,
            )

        assert second_outcome.attempts_made == 0
        assert "budget cap reached" in second_outcome.diagnosis


# ---------------------------------------------------------------------------
# TC-008: Sequential DAG parity (AC-008)
# Execution loop: DAG traversal, resume, UI-independence
# ---------------------------------------------------------------------------


_make_store = h.make_store
_register = h.register


class TestRunPipeline:
    def test_sequential_dag_matches_legacy_behavior(self, tmp_path):
        _write_contract(tmp_path, "s.review")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.a.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "c": {
                        "type": "script",
                        "script": "echo c",
                        "input": {"upstream_output": "${nodes.b.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-1")
        executed: list[str] = []
        outputs = {"a": "A", "b": "B", "c": "C"}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.output_schema:
                return json.dumps({"output": outputs[node.id]}), None
            return outputs[node.id], None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-1", pipeline_path, tmp_path, store)

        assert executed == ["a", "b", "c"]
        record = store.get_pipeline("pipe-1")
        assert record["status"] == "complete"
        assert store.get_completed_node_ids("pipe-1") == {"a", "b", "c"}

    def test_a_node_reading_from_a_distant_ancestor_waits_for_its_nearer_one(self, tmp_path):
        """A node with two producers must run after both, not after the first.

        The traversal enqueues a consumer every time any one of its producers
        completes, and a chain hides that: the other producers happen to be done
        already. They are not when a node reads a value from an early ancestor
        and another from a late one -- ``d`` below lands in the queue when ``a``
        finishes, ahead of the ``c`` it also depends on.

        `merge` is the engine's explicit synchronisation barrier, but nothing
        requires a plain join to use one, and `topological_order` counts every
        upstream when it validates. So a pipeline of this shape starts, validates
        and then runs its nodes out of order.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                    "c": {
                        "type": "script",
                        "script": "echo c",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.b.output}"},
                    },
                    "d": {
                        "type": "script",
                        "script": "echo d",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.c.output}",
                            "from_ancestor": "${nodes.a.output}",
                        },
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-join")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            return _typed_or_plain(node, "ok"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-join", pipeline_path, tmp_path, store)

        assert executed == ["a", "b", "c", "d"], (
            "d consumes c, so it cannot run before c has produced a value"
        )

    def test_execution_order_follows_dag_not_declaration(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-order")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.output_schema:
                return json.dumps({"output": "ok"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-order", pipeline_path, tmp_path, store)

        assert executed == ["a", "b"]

    def test_completed_nodes_skipped_on_resume(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-resume")
        store.record_node_start("pipe-resume", "a")
        store.record_node_complete("pipe-resume", "a", output="ok")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-resume", pipeline_path, tmp_path, store)

        assert "a" not in executed
        assert "b" in executed

    def test_edge_condition_false_suppresses_via_branch_semantics_not_when_gate(self, tmp_path):
        """REQ-EXTENSION-026 AC-001/AC-002: a deterministic edge condition
        (the `{from, when}` input-map object form) is evaluated at
        edge-traversal time in `_activate_consumers`, not at startup and not
        against config -- that is `_when_skipped_node_ids`'s job. A false
        condition suppresses the consumer with the SAME branch-suppression
        semantics an untaken `logic` arm gets: `never_ran`/`visited`, a
        `skipped` node_run row, never the `when:`-gate's hard
        `NodeExecutionError` (see the deliberate distinction at
        engine.py:7900-7912 this test pins). More edge-condition scenarios
        (transitive suppression, converge-with-one-arm-suppressed, fan-out
        interior) live in the focused module `tests/test_edge_conditions.py`.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "gated": {
                        "type": "script",
                        "script": "echo gated",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-edge-condition-pin")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "produce":
                return json.dumps({"score": 2}), None
            return _typed_or_plain(node, "ok"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-edge-condition-pin", pipeline_path, tmp_path, store)

        assert "gated" not in executed
        assert store.get_pipeline("pipe-edge-condition-pin")["status"] == "complete"

    def test_resume_restores_variable_scope_before_traversal(self, tmp_path):
        """AC-004 / TC-004: on resume the engine reads the full run_variables set
        in one pass before traversing the DAG. A downstream node resolves its
        ${nodes.*} input from the restored scope without its already-completed
        producer re-running, and the resolution is served from the pre-loaded
        snapshot rather than a lazy per-key disk read."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo payload",
                        "outputs": {"result": {"type": "string"}},
                    },
                    "consume": {
                        "type": "script",
                        "script": "echo consume",
                        "input": {"data": "${nodes.produce.result}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-restore")

        # Simulate a partial run: `produce` completed and persisted its per-key
        # output to run_variables, but `consume` never ran. Node executions are
        # keyed per run (REQ-PIPELINE-047), so seed the completion under the same
        # run the resume uses.
        run_id = "run-restore"
        store.record_node_start("pipe-restore", "produce", run_id=run_id)
        store.record_node_complete("pipe-restore", "produce", output="result", run_id=run_id)
        store.set_variable(run_id, "nodes.produce.output", "result", "restored-value", "string")

        # Prove the restore is load-bearing: fail if the resolver falls through
        # to a lazy per-key disk read for the producer's output instead of the
        # pre-loaded snapshot.
        original_get_variable = store.get_variable
        get_variable_calls: list[tuple[str, str]] = []

        def _tracking_get_variable(run_id_, scope_, key_):
            get_variable_calls.append((scope_, key_))
            return original_get_variable(run_id_, scope_, key_)

        store.get_variable = _tracking_get_variable

        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-restore", pipeline_path, tmp_path, store, run_id=run_id)

        assert "produce" not in executed
        assert "consume" in executed
        assert ("nodes.produce.output", "result") not in get_variable_calls

        variables = _query_run_variables(tmp_path / "state.db", run_id)
        assert variables["nodes.consume.input.data"] == "restored-value"

    def test_resume_snapshot_excludes_uncompleted_producer_so_fresh_output_wins(self, tmp_path):
        """AC-004 / bug-001: a producer's outputs may be persisted BEFORE the
        engine records its completion, so an interrupt in that window leaves
        persisted outputs behind for a node that is NOT completed and re-runs on
        resume. The restore snapshot must exclude those rows so the re-running
        producer's fresh output (written to the live store) wins -- the stale
        pre-interruption value must never shadow it."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo payload",
                        "outputs": {"result": {"type": "string"}},
                    },
                    "consume": {
                        "type": "script",
                        "script": "echo consume",
                        "input": {"data": "${nodes.produce.result}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-stale")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-stale", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-stale",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-stale",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        run_id = run["id"]

        # Simulate the interrupt window: `produce` persisted a per-key output on
        # the interrupted run but its completion was never recorded (no COMPLETED
        # node_run), so on resume it is NOT in the completion set and re-runs.
        store.set_variable(run_id, "nodes.produce.output", "result", "stale-value", "string")

        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            # The re-running producer emits a *different* value than the stale
            # pre-interruption one; the real output pipeline persists it via
            # `_validate_and_store_outputs`, overwriting the live-store row.
            if node.id == "produce":
                return '{"result": "fresh-value"}', None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-stale",
                pipeline_path,
                tmp_path,
                store,
                run_id=run_id,
                identity_store=identity_store,
            )

        # The producer re-ran (it was not completed) and its fresh output must
        # reach the consumer -- not the stale snapshot value.
        assert "produce" in executed
        assert "consume" in executed
        variables = _query_run_variables(tmp_path / "state.db", run_id)
        assert variables["nodes.consume.input.data"] == "fresh-value"

    def test_resume_with_completed_logic_node_activates_correct_branch(self, tmp_path):
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Ready?",
                    },
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"upstream_output": "${nodes.check.yes}"},
                    },
                    "fix": {
                        "type": "script",
                        "script": "echo fix",
                        "input": {"upstream_output": "${nodes.check.no}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-logic-resume")
        store.record_node_start("pipe-logic-resume", "check")
        store.record_node_complete("pipe-logic-resume", "check", output="yes")

        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-logic-resume", pipeline_path, tmp_path, store)

        assert "check" not in executed
        assert "done" in executed
        assert "fix" not in executed

    def test_logic_node_routes_to_correct_branch(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Ready?",
                    },
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"upstream_output": "${nodes.check.yes}"},
                    },
                    "fix": {
                        "type": "script",
                        "script": "echo fix",
                        "input": {"upstream_output": "${nodes.check.no}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-branch")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            output = "yes" if node.id == "check" else "ok"
            return output, None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-branch", pipeline_path, tmp_path, store)

        assert "check" in executed
        assert "done" in executed
        assert "fix" not in executed

    def test_logic_node_receives_branch_keys_from_consumers(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Ready?",
                    },
                    "pass_path": {
                        "type": "script",
                        "script": "echo pass",
                        "input": {"upstream_output": "${nodes.check.pass}"},
                    },
                    "fail_path": {
                        "type": "script",
                        "script": "echo fail",
                        "input": {"upstream_output": "${nodes.check.fail}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-keys")
        captured_keys: list[list[str] | None] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            captured_keys.append(branch_keys)
            return "pass" if node.type == NodeType.AGENT_ROUTER else "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-keys", pipeline_path, tmp_path, store)

        check_keys = next(k for k in captured_keys if k)
        assert set(check_keys) == {"pass", "fail"}

    def test_a_branch_target_with_another_upstream_edge_still_only_runs_on_its_branch(
        self, tmp_path
    ):
        """A branch target usually reads only its branch channel, so activation
        alone enforced the routing. One that also reads a value from an ordinary
        producer further upstream is a consumer of that producer too, and an
        ordinary producer activates every consumer unconditionally -- which ran
        every arm whichever key fired."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "context": {
                        "type": "script",
                        "script": "echo context",
                        "outputs": {"TAG": {"type": "string", "required": False}},
                    },
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Ready?",
                        "input": {"upstream_output": "${nodes.context.TAG}"},
                    },
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.check.yes}",
                            "tag": "${nodes.context.TAG}",
                        },
                    },
                    "fix": {
                        "type": "script",
                        "script": "echo fix",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.check.no}",
                            "tag": "${nodes.context.TAG}",
                        },
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-branch-extra-edge")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "check":
                return "yes", None
            if node.id == "context":
                return '{"TAG": "REQ-X"}', None
            return _typed_or_plain(node, "ok"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-branch-extra-edge", pipeline_path, tmp_path, store)

        assert "done" in executed
        assert "fix" not in executed

    def test_a_reference_to_a_branch_suppressed_arm_resolves_empty(self, tmp_path):
        """arch-003: a consumer past a branch join reads every arm so it can take
        whichever one ran. The arm that did not run has no recorded output, and
        that reference must resolve to an empty string rather than fail the run --
        which arm ran is a runtime decision, not a configuration error."""
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "context": {
                        "type": "script",
                        "script": "echo context",
                        "outputs": {"output": "stdout"},
                    },
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Ready?",
                        "input": {"upstream_output": "${nodes.context.output}"},
                    },
                    # bug-010: each arm reads ONLY its logic channel. An arm
                    # carrying a second, ordinary producer is what pulls it into
                    # the dispatch queue in the first place, so a fixture that
                    # gives every arm one pins a special case rather than the
                    # rule doc/nodes/agent_router.md states.
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.check.yes}"},
                    },
                    "fix": {
                        "type": "script",
                        "script": "echo fix",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.check.no}"},
                    },
                    "join": {
                        "type": "merge",
                        "converge": ["done.output", "fix.output"],
                    },
                    "report": {
                        "type": "script",
                        "script": "echo report",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.join.output}",
                            "from_done": "${nodes.done.output}",
                            "from_fix": "${nodes.fix.output}",
                        },
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-branch-join-read")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "check":
                return "yes", None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-branch-join-read", pipeline_path, tmp_path, store)

        assert "report" in executed
        assert "fix" not in executed
        variables = _query_run_variables(tmp_path / "state.db", "pipe-branch-join-read")
        assert variables["nodes.report.input.from_done"] == "output-of-done"
        assert variables["nodes.report.input.from_fix"] == ""

    def test_a_suppressed_arms_own_descendants_are_recorded_skipped(self, tmp_path):
        """bug-007: an arm is rarely one node. Everything transitively downstream
        of a suppressed arm with no other live producer must surface as a skipped
        node_run, the same contract the `when:`-skip path states (AC-004) --
        otherwise the subtree vanishes from the monitor with no row at all."""
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "context": {
                        "type": "script",
                        "script": "echo context",
                        "outputs": {"output": "stdout"},
                    },
                    "check": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Ready?",
                        "input": {"upstream_output": "${nodes.context.output}"},
                    },
                    # bug-010: each arm reads ONLY its logic channel. An arm
                    # carrying a second, ordinary producer is what pulls it into
                    # the dispatch queue in the first place, so a fixture that
                    # gives every arm one pins a special case rather than the
                    # rule doc/nodes/agent_router.md states.
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.check.yes}"},
                    },
                    "fix": {
                        "type": "script",
                        "script": "echo fix",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.check.no}"},
                    },
                    "fix_verify": {
                        "type": "script",
                        "script": "echo verify",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.fix.output}"},
                    },
                    "join": {
                        "type": "merge",
                        "converge": ["done.output", "fix_verify.output"],
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-branch-subtree")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-branch-subtree", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-branch-subtree",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-branch-subtree",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "check":
                return "yes", None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-branch-subtree",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert "fix" not in executed
        assert "fix_verify" not in executed
        by_id = {
            nr["short_id"] or nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])
        }
        assert by_id["fix"]["status"] == NodeRunStatus.SKIPPED.value
        assert by_id["fix_verify"]["status"] == NodeRunStatus.SKIPPED.value
        # The join keeps a live producer (the arm that ran) and is untouched.
        assert by_id["join"]["status"] == NodeRunStatus.COMPLETED.value

    def test_an_arm_is_not_dispatched_before_its_logic_producer_decides(self, tmp_path):
        """bug-008: an arm reading a second value from an ordinary producer is
        enqueued by that producer, so it can reach the head of the dispatch queue
        before the logic node has decided. It used to dispatch anyway and kill the
        run resolving ``${nodes.mode.<key>}`` against a node with no recorded
        output -- and whether that happened was decided by nothing but node NAME
        ORDER (the emitted YAML sorts node keys, so ``left_arm`` precedes
        ``mode``). The arm must wait for the decision instead.
        """
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "context": {
                        "type": "script",
                        "script": "echo context",
                        "outputs": {"output": "stdout"},
                    },
                    # Sorts BEFORE "mode", which is the whole point.
                    "left_arm": {
                        "type": "script",
                        "script": "echo left",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.mode.left}",
                            "context": "${nodes.context.output}",
                        },
                    },
                    "left_note": {
                        "type": "script",
                        "script": "echo note",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.mode.left}",
                            "context": "${nodes.context.output}",
                        },
                    },
                    "mode": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Which branch?",
                        "input": {"upstream_output": "${nodes.context.output}"},
                    },
                    "right_arm": {
                        "type": "script",
                        "script": "echo right",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.mode.right}",
                            "context": "${nodes.context.output}",
                        },
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-arm-order")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "mode":
                return "left", None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-arm-order", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-arm-order")["status"] == "complete"
        assert "left_arm" in executed
        assert "left_note" in executed
        assert "right_arm" not in executed
        # The arm waited: the decision landed before either arm dispatched.
        assert executed.index("mode") < executed.index("left_arm")

    def test_the_path_simulator_predicts_the_terminal_the_engine_reaches(self, tmp_path):
        """bug-009: `stub_paths` is the single source of truth for a stub run's
        expected terminal (AC-008), so the two must be pinned together. On a
        converge join whose every arm is suppressed they used to disagree -- the
        engine completed the join's consumer, the simulator predicted it blocked.
        """
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        nodes = {
            "context": {
                "type": "script",
                "script": "echo context",
                "outputs": {"output": "stdout"},
            },
            # Sorts first, so the arms are dequeued after the decision.
            "a_mode": {
                "type": "agent_router",
                "contract": "test-contract",
                "additional_context": "Which branch?",
                "input": {"upstream_output": "${nodes.context.output}"},
            },
            "left_arm": {
                "type": "script",
                "script": "echo left",
                "outputs": {"output": "stdout"},
                "input": {
                    "upstream_output": "${nodes.a_mode.left}",
                    "context": "${nodes.context.output}",
                },
            },
            "left_note": {
                "type": "script",
                "script": "echo note",
                "outputs": {"output": "stdout"},
                "input": {
                    "upstream_output": "${nodes.a_mode.left}",
                    "context": "${nodes.context.output}",
                },
            },
            "right_arm": {
                "type": "script",
                "script": "echo right",
                "outputs": {"output": "stdout"},
                "input": {
                    "upstream_output": "${nodes.a_mode.right}",
                    "context": "${nodes.context.output}",
                },
            },
            "left_join": {
                "type": "merge",
                "converge": ["left_arm.output", "left_note.output"],
            },
            "consume": {
                "type": "script",
                "script": "echo consume",
                "outputs": {"output": "stdout"},
                "input": {
                    "upstream_output": "${nodes.right_arm.output}",
                    "joined": "${nodes.left_join.output}",
                },
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        store = _make_store(tmp_path)
        _register(store, "pipe-sim-crosscheck")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-sim-crosscheck", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-sim-crosscheck",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-sim-crosscheck",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "a_mode":
                return "right", None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-sim-crosscheck",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert "consume" in executed
        assert "left_arm" not in executed
        by_id = {
            nr["short_id"] or nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])
        }
        for dead in ("left_arm", "left_note", "left_join"):
            assert by_id[dead]["status"] == NodeRunStatus.SKIPPED.value
        variables = _query_run_variables(tmp_path / "state.db", run["id"])
        assert variables["nodes.consume.input.joined"] == ""

        terminals = {
            path.path_id: path.expected_terminals
            for path in enumerate_paths(tmp_path, pipeline_path).paths
        }
        assert terminals["a_mode=right"] == ("consume",)

    def test_consumer_wired_to_two_independent_logic_nodes_is_suppressed_when_only_one_channel_fires(
        self, tmp_path
    ):
        """bug-011: a consumer wired to branch channels of TWO independent
        `logic` nodes must be suppressed as soon as it is untaken with respect
        to EITHER one, not spared just because the other one's channel fired.

        `_suppress_untaken_branches` used to compute "untaken" with OR
        semantics across every logic producer a consumer read from ('not
        any(...) matched'), so a consumer wired to logic1's CHOSEN branch and
        logic2's UN-CHOSEN branch still ran to completion. This directly
        contradicted `doc/nodes/agent_router.md` item 3 ("only the wired branch key
        activates") and diverged from `simulate_terminals`, which already
        enforces AND semantics across a node's references. This test forces
        both logic nodes in the SAME run -- a combination `enumerate_paths`
        itself can never generate, since `_decision_points` only forces one
        routing node at a time -- so it also exercises the case
        `enumerate_paths` cannot reach through a normal stub run.
        """
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        nodes = {
            "context": {
                "type": "script",
                "script": "echo context",
                "outputs": {"output": "stdout"},
            },
            "logic1": {
                "type": "agent_router",
                "contract": "test-contract",
                "additional_context": "Which branch (1)?",
                "input": {"upstream_output": "${nodes.context.output}"},
            },
            "logic2": {
                "type": "agent_router",
                "contract": "test-contract",
                "additional_context": "Which branch (2)?",
                "input": {"upstream_output": "${nodes.context.output}"},
            },
            # Wired to logic1's CHOSEN channel and logic2's UN-CHOSEN channel:
            # untaken with respect to logic2 alone must suppress this node,
            # regardless of logic1 matching.
            "consumer": {
                "type": "script",
                "script": "echo consumer",
                "outputs": {"output": "stdout"},
                "input": {
                    "one": "${nodes.logic1.a}",
                    "two": "${nodes.logic2.b}",
                },
            },
            "logic1_other": {
                "type": "script",
                "script": "echo logic1_other",
                "outputs": {"output": "stdout"},
                "input": {"upstream_output": "${nodes.logic1.not_a}"},
            },
            "logic2_other": {
                "type": "script",
                "script": "echo logic2_other",
                "outputs": {"output": "stdout"},
                "input": {"upstream_output": "${nodes.logic2.not_b}"},
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        store = _make_store(tmp_path)
        _register(store, "pipe-two-logic-crosscheck")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-two-logic-crosscheck", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-two-logic-crosscheck",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-two-logic-crosscheck",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "logic1":
                return "a", None
            if node.id == "logic2":
                return "not_b", None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-two-logic-crosscheck",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        # logic1 chose the channel 'consumer' reads, but logic2 did NOT choose
        # 'b' -- 'consumer' must be suppressed. 'logic2_other', wired to
        # logic2's actually-chosen 'not_b' channel, must run.
        assert "consumer" not in executed
        assert "logic1_other" not in executed
        assert "logic2_other" in executed
        by_id = {
            nr["short_id"] or nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])
        }
        assert by_id["consumer"]["status"] == NodeRunStatus.SKIPPED.value

        # The path simulator must agree with the engine on this exact
        # topology when both independent decisions are forced simultaneously
        # -- a combination `enumerate_paths` cannot generate on its own.
        config = load_pipeline_config(pipeline_path)
        terminals = simulate_terminals(config, set(), {"logic1": "a", "logic2": "not_b"})
        assert "consumer" not in terminals
        assert "logic2_other" in terminals

    def test_consumer_reading_two_channels_of_same_logic_producer_uses_or_within_semantics(
        self, tmp_path
    ):
        """bug-012: a consumer reading TWO channels of the SAME logic producer
        is satisfied for that producer if EITHER channel fired (OR-within),
        while a second, INDEPENDENT logic producer it is also wired to must
        still match (AND-across). `simulate_terminals` used to gate on a
        per-(producer, channel) REF instead of aggregating per producer like
        `_suppress_untaken_branches` does, so a ref to the one channel logic1
        did NOT fire looked like an unsatisfied, non-untaken blocker even
        though the OTHER channel this same node reads from logic1 DID fire --
        wrongly predicting the consumer blocked when the real engine runs it.
        This test forces both logic nodes in the same run (a combination
        `enumerate_paths` cannot generate on its own) and asserts `run_pipeline`
        and `simulate_terminals` agree the consumer runs and its downstream is
        the terminal.
        """
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        nodes = {
            "context": {
                "type": "script",
                "script": "echo context",
                "outputs": {"output": "stdout"},
            },
            "logic1": {
                "type": "agent_router",
                "contract": "test-contract",
                "additional_context": "Which branch (1)?",
                "input": {"upstream_output": "${nodes.context.output}"},
            },
            "logic2": {
                "type": "agent_router",
                "contract": "test-contract",
                "additional_context": "Which branch (2)?",
                "input": {"upstream_output": "${nodes.context.output}"},
            },
            # Reads TWO channels of logic1 (OR-within: satisfied since logic1
            # fires 'b') AND is wired to logic2's channel 'y' (AND-across:
            # logic2 also fires 'y', so both producers are satisfied).
            "consumer": {
                "type": "script",
                "script": "echo consumer",
                "outputs": {"output": "stdout"},
                "input": {
                    "one": "${nodes.logic1.a}",
                    "two": "${nodes.logic1.b}",
                    "three": "${nodes.logic2.y}",
                },
            },
            "consumer_downstream": {
                "type": "script",
                "script": "echo consumer_downstream",
                "outputs": {"output": "stdout"},
                "input": {"upstream_output": "${nodes.consumer.output}"},
            },
            "logic2_other": {
                "type": "script",
                "script": "echo logic2_other",
                "outputs": {"output": "stdout"},
                "input": {"upstream_output": "${nodes.logic2.z}"},
            },
        }
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
        store = _make_store(tmp_path)
        _register(store, "pipe-logic-or-within-crosscheck")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-logic-or-within-crosscheck", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-logic-or-within-crosscheck",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-logic-or-within-crosscheck",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "logic1":
                return "b", None
            if node.id == "logic2":
                return "y", None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-logic-or-within-crosscheck",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        # logic1 fired 'b' -- one of the two channels 'consumer' reads from
        # it -- and logic2 fired the channel 'consumer' is wired to, so the
        # real engine runs 'consumer' and its downstream. logic2_other, wired
        # to logic2's un-chosen 'z' channel, must be suppressed.
        assert "consumer" in executed
        assert "consumer_downstream" in executed
        assert "logic2_other" not in executed
        by_id = {
            nr["short_id"] or nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])
        }
        assert by_id["logic2_other"]["status"] == NodeRunStatus.SKIPPED.value

        # The path simulator must agree with the engine on this exact
        # topology when both independent decisions are forced simultaneously.
        config = load_pipeline_config(pipeline_path)
        terminals = simulate_terminals(config, set(), {"logic1": "b", "logic2": "y"})
        assert "consumer" not in terminals
        assert "consumer_downstream" in terminals
        assert "logic2_other" not in terminals

    def test_node_failure_marks_pipeline_failed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-fail")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=NodeExecutionError("step failed"),
        ):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-fail", pipeline_path, tmp_path, store)

        record = store.get_pipeline("pipe-fail")
        assert record["status"] == "failed"

    def test_node_failure_records_incident(self, tmp_path):
        """A terminal node failure automatically writes one incident row.

        The producer is engine-side and headless: no server, no UI, no
        watchdog is attached in this test.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-incident")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=NodeExecutionError("step failed"),
        ):
            with pytest.raises(NodeExecutionError):
                run_pipeline("pipe-incident", pipeline_path, tmp_path, store)

        incidents = store.list_incidents(run_id="pipe-incident")
        assert len(incidents) == 1
        incident = incidents[0]
        assert incident["pipeline_id"] == "pipe-incident"
        assert incident["node_id"] == "step"
        assert incident["node_type"] == "script"
        assert incident["failure_reason"] == "step failed"
        assert incident["severity"] == "error"
        assert incident["resolved"] == 0
        assert incident["occurrence_count"] == 1

    def test_repeat_identical_failure_dedupes_into_one_incident(self, tmp_path):
        """Re-executing the same failing node in one run increments the count.

        A resume (or loop/retry construct) re-fails the node identically; the
        incident store keeps one row with an occurrence count rather than
        clone records.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dedupe")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=NodeExecutionError("step failed"),
        ):
            for _ in range(3):
                with pytest.raises(NodeExecutionError):
                    run_pipeline("pipe-dedupe", pipeline_path, tmp_path, store)

        incidents = store.list_incidents(run_id="pipe-dedupe")
        assert len(incidents) == 1
        assert incidents[0]["occurrence_count"] == 3

    def test_different_failure_reason_opens_second_incident(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-two-reasons")

        for reason in ("boom alpha", "boom beta"):
            with patch(
                "artalized_pipeline.engine.execute_node",
                side_effect=NodeExecutionError(reason),
            ):
                with pytest.raises(NodeExecutionError):
                    run_pipeline("pipe-two-reasons", pipeline_path, tmp_path, store)

        incidents = store.list_incidents(run_id="pipe-two-reasons")
        assert len(incidents) == 2
        assert {i["failure_reason"] for i in incidents} == {"boom alpha", "boom beta"}

    def test_incident_keyed_by_identity_run_id_when_given(self, tmp_path):
        """Server-driven runs key incidents by the identity ``runs.id``."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-run-scoped")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-run-scoped", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-run-scoped",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=NodeExecutionError("step failed"),
        ):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    "pipe-run-scoped",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        incidents = store.list_incidents(run_id=run["id"])
        assert len(incidents) == 1
        assert incidents[0]["run_id"] == run["id"]
        # The pipeline filter matches through the runs table join as well.
        assert store.list_incidents(pipeline_id="pipe-run-scoped") == incidents

    def test_run_pipeline_requires_no_ui(self, tmp_path):
        import artalized_pipeline.engine as engine_module

        source = Path(engine_module.__file__).read_text()
        assert "import ui" not in source
        assert "from ui" not in source
        assert "artalized.ui" not in source

    def test_run_pipeline_writes_node_runs_when_given_run_id(self, tmp_path):
        """REQ-SERVER-016 AC-002: per-node lifecycle rows materialised on a real run.

        When `run_pipeline` is invoked with both an `identity_store` and a
        `run_id`, every executed non-FAN_OUT node produces a `node_runs` row
        transitioned from `running` to a terminal status.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-node-runs")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-node-runs", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-node-runs",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.output_schema:
                return json.dumps({"output": "ok"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-node-runs",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        node_runs = identity_store.list_node_runs(run["id"])
        node_ids = {nr["node_id"] for nr in node_runs}
        assert node_ids == {"a", "b"}
        for nr in node_runs:
            assert nr["status"] == "completed"
            assert nr["end_timestamp"] is not None

    def test_run_pipeline_captures_node_output_per_type(self, tmp_path):
        """REQ-PIPELINE-057 AC-001/006: output + output_detail persisted per node type.

        A script and a logic node each record their produced output on the
        node_runs row; the logic node's output_detail also carries its
        selected channel and the evaluated criteria. (Agent-node detail is the
        same call site and is covered by the `_build_node_output_detail` unit
        test below, which avoids the agent's contract/model-mapping setup.)
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "build": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"output": "stdout"},
                    },
                    "route": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Is the change safe to merge?",
                        "input": {"upstream_output": "${nodes.build.output}"},
                    },
                    "pass_path": {
                        "type": "script",
                        "script": "echo pass",
                        "input": {"upstream_output": "${nodes.route.approve}"},
                    },
                    "fail_path": {
                        "type": "script",
                        "script": "echo fail",
                        "input": {"upstream_output": "${nodes.route.reject}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-node-output")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-node-output", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-node-output",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-output",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.type == NodeType.AGENT_ROUTER:
                return "approve", None
            if node.id == "build":
                # "build" declares a typed 'output' key (REQ-PIPELINE-034
                # AC-010 requires an explicit outputs: schema for any node
                # referenced downstream), so its captured output is the JSON
                # payload the engine's typed-output validation expects.
                return json.dumps({"output": "hi\n"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-node-output",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        by_id = {nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])}

        # Script node: combined output text captured, detail tags it as a script.
        assert json.loads(by_id["build"]["output"])["output"] == "hi\n"
        assert json.loads(by_id["build"]["output_detail"])["kind"] == "script"

        # Logic node: selected channel == output, criteria carried in detail.
        assert by_id["route"]["output"] == "approve"
        logic_detail = json.loads(by_id["route"]["output_detail"])
        assert logic_detail["kind"] == "agent_router"
        assert logic_detail["selected_channel"] == "approve"
        assert logic_detail["criteria"] == "Is the change safe to merge?"

    def test_routing_script_node_persists_real_stdout_not_channel_key(self, tmp_path):
        """REQ-PIPELINE-057 bug-001: a routing script node's persisted output is
        the matched channel key, but its output_detail surfaces the real
        stdout/stderr (captured via the engine's output_sink) plus the routed
        channel — so the monitor never mislabels the channel key as stdout."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "validate": {
                        "type": "script",
                        "script": "validate.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"0": "validated"},
                            "default": "validation_failed",
                        },
                    },
                    "ok_path": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"x": "${nodes.validate.validated}"},
                    },
                    "fail_path": {
                        "type": "script",
                        "script": "echo fail",
                        "input": {"x": "${nodes.validate.validation_failed}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-routing-output")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-routing-output", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-routing-output",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-routing",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            output_sink=None,
            **kwargs,
        ):
            if node.id == "validate":
                # Routing node: the engine receives the channel key as output and
                # the real stdout/stderr through the sink.
                if output_sink is not None:
                    output_sink["stdout"] = "all checks passed\n"
                    output_sink["stderr"] = "warning: deprecated\n"
                return "validated", None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-routing-output",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        by_id = {nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])}
        # The persisted output is the routed channel key (routing semantics).
        assert by_id["validate"]["output"] == "validated"
        detail = json.loads(by_id["validate"]["output_detail"])
        assert detail["kind"] == "script"
        assert detail["routed_channel"] == "validated"
        # The real script output is surfaced, NOT the channel key.
        assert detail["stdout"] == "all checks passed\n"
        assert detail["stderr"] == "warning: deprecated\n"
        assert detail["stdout"] != "validated"

    def test_converge_merge_persists_passthrough_output_on_node_run(self, tmp_path):
        """REQ-UI-058 arch-002: a converge-form merge persists the resolving
        branch's pass-through output on its node_run row, tagged
        ``kind: merge`` with the source node, so the monitor can surface which
        branch's output was carried forward instead of only a static
        synchronisation string. A pure sync barrier still records no output."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "route": {
                        "type": "agent_router",
                        "contract": "route",
                        "additional_context": "auto or approval-needed",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "gate": {
                        "type": "script",
                        "script": "echo gated",
                        "input": {"upstream_output": "${nodes.route.approval-needed}"},
                        "outputs": {"output": "stdout"},
                    },
                    "merge": {
                        "type": "merge",
                        "converge": ["route.auto", "gate.output"],
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-merge-output")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-merge-output", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-merge-output",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-merge",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.type == NodeType.AGENT_ROUTER:
                # Route to `auto` (referenced only by the converge join), so the
                # merge passes through the route node's stored output.
                return "auto", None
            if node.output_schema:
                return json.dumps({"output": "ok"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-merge-output",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        by_id = {nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])}
        # The converge merge carries the resolving branch's output, tagged so the
        # monitor renders it as merge pass-through with its source node.
        assert by_id["merge"]["output"] == "auto"
        merge_detail = json.loads(by_id["merge"]["output_detail"])
        assert merge_detail["kind"] == "merge"
        assert merge_detail["source_label"] == "route"

    def test_build_node_output_detail_per_kind(self):
        """REQ-PIPELINE-057: the detail blob tags each node kind for the UI."""
        agent = PipelineNode(id="draft", type=NodeType.AGENT)
        agent_detail = json.loads(_build_node_output_detail(agent, "transcript text", None))
        assert agent_detail == {"kind": "agent"}

        script = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hi")
        assert json.loads(_build_node_output_detail(script, "hi\n", None)) == {"kind": "script"}

        # Routing script node (bug-001): `output` is the matched channel key, so
        # the detail surfaces the real stdout/stderr plus the routed channel
        # instead of mislabelling the channel key as the script's stdout.
        routing_script = PipelineNode(
            id="validate",
            type=NodeType.SCRIPT,
            script="./validate.sh",
            outputs_config=ScriptOutputsConfig(
                mode="return_code",
                map={"0": "validated"},
                default="validation_failed",
            ),
        )
        routing_detail = json.loads(
            _build_node_output_detail(
                routing_script,
                "validated",
                None,
                ("all checks passed\n", "warning: deprecated flag\n"),
            )
        )
        assert routing_detail["kind"] == "script"
        assert routing_detail["routed_channel"] == "validated"
        assert routing_detail["stdout"] == "all checks passed\n"
        assert routing_detail["stderr"] == "warning: deprecated flag\n"
        # The channel key must never be surfaced as the script's stdout.
        assert routing_detail["stdout"] != "validated"

        logic = PipelineNode(id="route", type=NodeType.AGENT_ROUTER)
        logic_detail = json.loads(_build_node_output_detail(logic, "approve", "Is it safe?"))
        assert logic_detail["kind"] == "agent_router"
        assert logic_detail["selected_channel"] == "approve"
        assert logic_detail["criteria"] == "Is it safe?"

        # Logic node without criteria still records the selected channel.
        logic_no_crit = json.loads(_build_node_output_detail(logic, "approve", None))
        assert "criteria" not in logic_no_crit
        assert logic_no_crit["selected_channel"] == "approve"

        # Non-output node kinds (e.g. start) carry no type-specific detail.
        start = PipelineNode(id="begin", type=NodeType.START)
        assert _build_node_output_detail(start, "", None) is None

    def test_fan_out_merge_pipeline_reruns_against_same_store(self, tmp_path):
        """A fan-out + merge pipeline must complete on every run, not just the first.

        Fan-out instance rows are keyed per run (pipeline_id, run_id, node_id,
        instance_index), so a second trigger against the same persisted store
        re-spawns all branches under a fresh run rather than colliding with the
        prior run's rows (which previously left the downstream merge sync barrier
        stuck). Each run's merge reaches its terminal state, and every run's
        branches are preserved as history (REQ-PIPELINE-047 AC-001/AC-002).
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "regions": {
                        "type": "fan-out",
                        "items": ["one", "two"],
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-fan-rerun")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-fan-rerun", "main")

        run_ids: list[str] = []
        for _ in range(2):
            run = identity_store.create_run(
                pipeline_id="pipe-fan-rerun",
                branch_id=branch["id"],
                trigger_source="api",
                dag_snapshot_id="snap-test",
            )
            identity_store.transition_run(run["id"], RunStatus.RUNNING)
            run_ids.append(run["id"])
            run_pipeline(
                "pipe-fan-rerun",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )
            node_runs = {
                nr["node_id"]: nr["status"] for nr in identity_store.list_node_runs(run["id"])
            }
            # The merge sync barrier fired and completed for this run.
            assert node_runs.get("sync") == "completed"
            # Exactly this run's two fan-out branches are recorded.
            assert (
                store.count_completed_instances("pipe-fan-rerun", "regions", run_id=run["id"]) == 2
            )

        # Both runs' branches coexist in the store — the second run re-spawned
        # under its own run_id instead of overwriting the first run's history.
        assert run_ids[0] != run_ids[1]
        for run_id in run_ids:
            rows = store.get_instance_rows("pipe-fan-rerun", "regions", run_id=run_id)
            assert [row["output"] for row in rows] == ["one", "two"]
        # Querying without a run scope (legacy pipeline_id default) sees neither
        # run's rows, confirming instances are stored under the run, not the
        # pipeline id.
        assert store.count_completed_instances("pipe-fan-rerun", "regions") == 0

    def test_run_pipeline_marks_node_run_failed_on_node_failure(self, tmp_path):
        """REQ-SERVER-016 AC-002: a failing node transitions its node_runs row to `failed`."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "false"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-node-fail")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-node-fail", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-node-fail",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-fail",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def boom(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            raise NodeExecutionError(f"node {node.id} blew up")

        with patch("artalized_pipeline.engine.execute_node", side_effect=boom):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    "pipe-node-fail",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        node_runs = identity_store.list_node_runs(run["id"])
        assert len(node_runs) == 1
        assert node_runs[0]["status"] == "failed"
        assert node_runs[0]["end_timestamp"] is not None

    def test_run_pipeline_marks_node_run_failed_on_unexpected_exception(self, tmp_path):
        """REQ-SERVER-016 AC-002: the node_runs row must reach a terminal
        status even when the executor raises a non-NodeExecutionError
        (e.g. FileNotFoundError when the AI tool binary is missing).
        Without the broadened except clause, the row stranded in `running`
        and the monitor pane never resolved.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "false"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-node-unexpected-fail")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-node-unexpected-fail", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-node-unexpected-fail",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-unexpected",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def boom(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            # Mirrors the real-world failure mode: ai_tool binary missing
            # surfaces as FileNotFoundError from subprocess.run, NOT as a
            # NodeExecutionError. The engine's catch must still mark the
            # node_runs row failed.
            raise FileNotFoundError(2, "No such file or directory", "noop")

        with patch("artalized_pipeline.engine.execute_node", side_effect=boom):
            with pytest.raises(FileNotFoundError):
                run_pipeline(
                    "pipe-node-unexpected-fail",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        node_runs = identity_store.list_node_runs(run["id"])
        assert len(node_runs) == 1
        assert node_runs[0]["status"] == "failed"
        assert node_runs[0]["end_timestamp"] is not None
        # Engine forwards str(exc) so the monitor pane can render the error.
        assert "noop" in (node_runs[0]["failure_reason"] or "")

    def test_run_pipeline_persists_captured_output_on_script_node_failure(self, tmp_path):
        """REQ-UI-058 bug-013: a script that writes diagnostic output before
        dying must have that output persisted on the node_runs row. Without
        this the monitor pane shows "No output recorded" even though the
        script explained why it failed on stdout/stderr before exiting."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "boom.sh"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-node-fail-output")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-node-fail-output", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-node-fail-output",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-fail-output",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def boom(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            output_sink=None,
            **kwargs,
        ):
            # Mirrors execute_script_node's real behaviour (runner.py): stash
            # the captured stdout/stderr in the sink before raising.
            if output_sink is not None:
                output_sink["stdout"] = "starting optimization...\n"
                output_sink["stderr"] = "fatal: disk full\n"
            raise NodeExecutionError(
                f"Script node '{node.id}' exited with code 1: "
                "starting optimization...\nfatal: disk full\n"
            )

        with patch("artalized_pipeline.engine.execute_node", side_effect=boom):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    "pipe-node-fail-output",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        node_runs = identity_store.list_node_runs(run["id"])
        assert len(node_runs) == 1
        node_run = node_runs[0]
        assert node_run["status"] == "failed"
        assert "disk full" in (node_run["failure_reason"] or "")
        assert node_run["output"] == "starting optimization...\nfatal: disk full\n"
        detail = json.loads(node_run["output_detail"])
        assert detail["kind"] == "script"
        assert detail["stdout"] == "starting optimization...\n"
        assert detail["stderr"] == "fatal: disk full\n"

    def test_unrouted_script_exit_records_stderr_in_failure_reason(self, tmp_path):
        """REQ-PIPELINE-056 AC-001: `_match_return_code` reports the exit code
        and the map keys it tried, but never the script's own error text. The
        node's captured stderr must reach `node_runs.failure_reason` so the
        reason names the actual failure rather than only the routing miss."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "boom.sh"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-unrouted-exit")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-unrouted-exit", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-unrouted-exit",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-unrouted",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def boom(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            output_sink=None,
            **kwargs,
        ):
            # Mirrors _match_return_code: the raised message describes the
            # routing miss only -- the real cause lives in stderr.
            if output_sink is not None:
                output_sink["stdout"] = ""
                output_sink["stderr"] = "PRECONDITION FAILED: Nothing to optimize.\n"
            raise NodeExecutionError(
                f"Script node '{node.id}' (mode: return_code): exit code 1 "
                "did not match any map entry ['success'] and no default is configured"
            )

        with patch("artalized_pipeline.engine.execute_node", side_effect=boom):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    "pipe-unrouted-exit",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        node_runs = identity_store.list_node_runs(run["id"])
        assert len(node_runs) == 1
        node_run = node_runs[0]
        assert node_run["status"] == "failed"
        failure_reason = node_run["failure_reason"] or ""
        assert "PRECONDITION FAILED: Nothing to optimize." in failure_reason
        assert "did not match any map entry" in failure_reason

    def test_compose_node_failure_reason_does_not_duplicate_stderr(self):
        """An executor that already embeds its captured stderr in the exception
        message must not have it appended a second time."""
        sink = {"stdout": "", "stderr": "fatal: disk full\n"}
        exc = NodeExecutionError("Script node 'a' exited with code 1: fatal: disk full")

        composed = _compose_node_failure_reason(exc, sink)

        assert composed.count("fatal: disk full") == 1

    def test_compose_node_failure_reason_without_captured_stderr(self):
        """A failure that produced no stderr (or happened before the script ran)
        keeps the bare exception message -- no empty `stderr:` suffix."""
        assert _compose_node_failure_reason(NodeExecutionError("boom"), {}) == "boom"
        assert (
            _compose_node_failure_reason(
                NodeExecutionError("boom"), {"stdout": "x", "stderr": "  \n"}
            )
            == "boom"
        )

    def test_stderr_tail_keeps_trailing_portion_when_oversize(self):
        """The tail is kept, not the head: a script that logs progress before
        dying puts the actual error on its last lines."""
        stderr = ("noise line\n" * 5000) + "fatal: the real error\n"

        tail = _stderr_tail(stderr)

        assert tail.endswith("fatal: the real error")
        assert tail.startswith("... [earlier stderr elided]")
        assert len(tail) <= 2000

    def test_stderr_tail_returns_short_stderr_unchanged(self):
        assert _stderr_tail("  boom\n") == "boom"

    def test_run_pipeline_redacts_secret_in_node_failure_reason(self, tmp_path):
        """bug-006: the engine writes `failure_reason=str(exc)` straight into
        `transition_node_run` from its own subprocess -- unlike the rare
        orphaned-subprocess server-side path, this write was never
        sanitized. A script node whose captured stderr embeds a
        secret-shaped fragment (e.g. a leaked credential) must not reach
        `node_runs.failure_reason` unredacted, since the UI failure banner
        renders it verbatim."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "boom.sh"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-node-fail-secret")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-node-fail-secret", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-node-fail-secret",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-fail-secret",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def boom(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            output_sink=None,
            **kwargs,
        ):
            raise NodeExecutionError(
                f"Script node '{node.id}' exited with code 1: "
                "fatal: auth failed, api_key=sk-verysecretvalue1234"
            )

        with patch("artalized_pipeline.engine.execute_node", side_effect=boom):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    "pipe-node-fail-secret",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        node_runs = identity_store.list_node_runs(run["id"])
        assert len(node_runs) == 1
        failure_reason = node_runs[0]["failure_reason"] or ""
        assert "sk-verysecretvalue1234" not in failure_reason
        assert "<redacted>" in failure_reason

    def test_run_pipeline_skips_node_runs_when_run_id_omitted(self, tmp_path):
        """Backwards compatibility: legacy callers without a run_id write no node_runs."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"a": {"type": "script", "script": "echo a"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-no-run-id")
        identity_store = _make_identity_store(tmp_path)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-no-run-id",
                pipeline_path,
                tmp_path,
                store,
                identity_store=identity_store,
            )

        # No run row exists, so list_node_runs against any id returns empty.
        with identity_store._connect() as conn:
            count = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
        assert count == 0

    def test_run_pipeline_writes_per_run_node_runs_across_multiple_runs(self, tmp_path):
        """Regression: cross-run state leak in engine_node_executions caused
        the engine to skip nodes (no node_runs row) on every run after the
        first when run_id mode was used. With per-run scoping each run must
        produce its own complete set of node_runs rows.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-cross-run")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-cross-run", "main")

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.output_schema:
                return json.dumps({"output": "ok"}), None
            return "ok", None

        run_ids: list[str] = []
        for label in ("first", "second"):
            run = identity_store.create_run(
                pipeline_id="pipe-cross-run",
                branch_id=branch["id"],
                trigger_source="api",
                dag_snapshot_id=f"snap-{label}",
            )
            identity_store.transition_run(run["id"], RunStatus.RUNNING)
            with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
                run_pipeline(
                    "pipe-cross-run",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )
            run_ids.append(run["id"])

        for run_id in run_ids:
            node_runs = identity_store.list_node_runs(run_id)
            node_ids = {nr["node_id"] for nr in node_runs}
            assert node_ids == {"a", "b"}, (
                f"Run {run_id} should have node_runs for both nodes, got {node_ids}"
            )
            for nr in node_runs:
                assert nr["status"] == "completed"
                assert nr["end_timestamp"] is not None

    def test_activatable_watch_node_arms_branch_non_blocking(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "setup": {
                        "type": "script",
                        "script": "echo setup",
                        "outputs": {"output": "stdout"},
                    },
                    "guard": {
                        "type": "watch",
                        "run_lane": "watchdog",
                        "condition": {"type": "git.commit"},
                        "input": {"upstream_output": "${nodes.setup.output}"},
                    },
                    "next": {
                        "type": "script",
                        "script": "echo next",
                        "input": {"upstream_output": "${nodes.guard.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watch-arm")
        identity_store = _make_identity_store(tmp_path)
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.output_schema:
                return json.dumps({"output": "ok"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "pipe-watch-arm", pipeline_path, tmp_path, store, identity_store=identity_store
            )

        assert executed == ["setup", "next"]
        branch = identity_store.get_branch("pipe-watch-arm", "watchdog")
        assert branch is not None
        assert branch["branch_name"] == "watchdog"
        assert store.get_completed_node_ids("pipe-watch-arm") == {"setup", "guard", "next"}

    def test_activatable_watch_node_without_identity_store_raises(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "setup": {
                        "type": "script",
                        "script": "echo setup",
                        "outputs": {"output": "stdout"},
                    },
                    "guard": {
                        "type": "watch",
                        "run_lane": "watchdog",
                        "condition": {"type": "git.commit"},
                        "input": {"upstream_output": "${nodes.setup.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-watch-no-identity")

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.output_schema:
                return json.dumps({"output": "ok"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(
                RuntimeError, match="activatable watch node requires an identity_store"
            ):
                run_pipeline("pipe-watch-no-identity", pipeline_path, tmp_path, store)

    def test_entry_point_watch_node_unaffected_by_changes(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, _watch_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-watch-entry")
        config = load_pipeline_config(pipeline_path)
        gate = next(n for n in config.nodes if n.id == "gate")
        assert gate.input_map == {}
        assert gate.watch_config.run_lane == "main"

    def _inputs_pipeline(self) -> dict:
        """A pipeline whose node param references external inputs via ${pipeline.*}.

        `source` is required (no default); `mode` declares a default so the
        omitted-from-trigger case exercises default application.
        """
        return _minimal_pipeline(
            {
                "consumer": {
                    "type": "script",
                    "script": "echo ok",
                    "input": {
                        "source": "${pipeline.source}",
                        "mode": "${pipeline.mode}",
                    },
                }
            },
            inputs={
                "source": {
                    "type": "text",
                    "label": "Source",
                    "source": "external",
                },
                "mode": {
                    "type": "choice",
                    "label": "Mode",
                    "source": "external",
                    "default": "default",
                    "choices": ["default", "2-pass"],
                },
            },
        )

    def test_run_id_path_binds_trigger_metadata_inputs_to_pipeline_scope(self, tmp_path):
        """bug-006 regression: a server-triggered (`--run-id`) run must load the
        run row's `trigger_metadata` inputs into the `${pipeline.*}` scope so a
        node input map referencing `${pipeline.<input_id>}` resolves. This is
        the exact path that shipped broken — the in-process `initial_inputs`
        path and the node-script-direct tests do NOT cover it.
        """
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, self._inputs_pipeline())
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("test-pipeline", "main")
        # The server serialises the validated trigger inputs as JSON into
        # trigger_metadata. `mode` is intentionally omitted so its declared
        # default applies (REQ-PIPELINE-035 AC-002).
        run = identity_store.create_run(
            pipeline_id="test-pipeline",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
            trigger_metadata=json.dumps({"source": "feature/payments"}),
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            # No initial_inputs: the engine must source them from trigger_metadata.
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        # The node's input map resolved against the trigger-supplied value and
        # the declared default — proving ${pipeline.*} bound correctly.
        assert store.get_variable(run["id"], "nodes.consumer.input", "source") == "feature/payments"
        assert store.get_variable(run["id"], "nodes.consumer.input", "mode") == "default"

    def test_explicit_initial_inputs_take_precedence_over_trigger_metadata(self, tmp_path):
        """The in-process path passes initial_inputs explicitly; those win over
        any trigger_metadata so the two binding sources never double-apply."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, self._inputs_pipeline())
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("test-pipeline", "main")
        run = identity_store.create_run(
            pipeline_id="test-pipeline",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
            trigger_metadata=json.dumps({"source": "from-metadata"}),
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
                initial_inputs={"source": "from-explicit", "mode": "2-pass"},
            )

        assert store.get_variable(run["id"], "nodes.consumer.input", "source") == "from-explicit"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-078: named base_session resolution and startup validation
# (AC-002, AC-003, AC-008)
# ---------------------------------------------------------------------------


def _write_output_contract(root: Path, name: str) -> None:
    """Write ``.artalized/contracts/<name>.json`` with no declared output schema.

    Separate from ``_write_contract`` (which writes the agent bundle at
    ``.artalized/nodes/<name>/contract.json``): a run_pipeline() test that
    reaches output validation (``_resolve_node_output_schema``) needs the
    contract itself resolvable via ``load_contract``, not just the bundle
    directory ``_validate_node_agent_dir`` checks at startup.
    """
    contracts_dir = root / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{name}.json").write_text(
        json.dumps({"name": name, "input": None, "output": {}})
    )


class TestBaseSessionResolution:
    """TC-001/TC-002/TC-003a/TC-008."""

    def _named_base_pipeline(self, extra_nodes: dict | None = None) -> dict:
        """A base -> sibling -> consumer chain; consumer declares base_session."""
        nodes = {
            "base": {"type": "agent", "contract": "c.impl", "context": "fresh"},
            "sibling": {
                "type": "agent",
                "contract": "c.impl",
                "context": "shared",
                "input": {"upstream_output": "${nodes.base.output}"},
            },
            "consumer": {
                "type": "agent",
                "contract": "c.impl",
                "context": "shared",
                "base_session": "base",
                "input": {"upstream_output": "${nodes.sibling.output}"},
            },
        }
        if extra_nodes:
            nodes.update(extra_nodes)
        return _minimal_pipeline(nodes)

    def test_command_construction_uses_named_base_not_sibling(self, tmp_path):
        """TC-003a: consumer's dispatched session id is base's, never sibling's."""
        _write_contract(tmp_path, "c.impl")
        _write_output_contract(tmp_path, "c.impl")
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, self._named_base_pipeline())
        store = _make_store(tmp_path)
        _register(store, "named-base")

        session_ids = {"base": "session-base", "sibling": "session-sibling"}
        captured: dict[str, object] = {}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.id == "consumer":
                captured["predecessor_session_id"] = predecessor_session_id
                return "ok", None
            return f"out-{node.id}", session_ids[node.id]

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("named-base", pipeline_path, tmp_path, store)

        assert captured["predecessor_session_id"] == "session-base"
        assert captured["predecessor_session_id"] != "session-sibling"

    def test_omitted_and_predecessor_literal_resolve_same_session(self, tmp_path):
        """TC-001 regression: omitting the field and 'predecessor' agree."""
        _write_contract(tmp_path, "c.impl")
        _write_model_mapping(tmp_path)

        def pipeline_for(base_session_value):
            nodes = {
                "base": {"type": "agent", "contract": "c.impl"},
            }
            step = {
                "type": "agent",
                "contract": "c.impl",
                "context": "shared",
                "input": {"upstream_output": "${nodes.base.output}"},
            }
            if base_session_value is not None:
                step["base_session"] = base_session_value
            nodes["step"] = step
            return _minimal_pipeline(nodes)

        results = {}
        for label, base_session_value in (("omitted", None), ("predecessor", "predecessor")):
            root = tmp_path / label
            root.mkdir()
            _write_contract(root, "c.impl")
            _write_output_contract(root, "c.impl")
            _write_model_mapping(root)
            pipeline_path = _write_pipeline(root, pipeline_for(base_session_value))
            store = _make_store(root)
            _register(store, "pipe")
            captured: dict[str, object] = {}

            def fake_execute(
                node,
                config,
                workspace_root,
                model_mapping,
                pipeline_id,
                predecessor_session_id=None,
                branch_keys=None,
                **kwargs,
            ):
                if node.id == "step":
                    captured["predecessor_session_id"] = predecessor_session_id
                    return "ok", None
                return "base-out", "session-base"

            with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
                run_pipeline("pipe", pipeline_path, root, store)

            results[label] = captured["predecessor_session_id"]

        assert results["omitted"] == results["predecessor"] == "session-base"

    def test_named_base_not_a_node_id_refused(self, tmp_path):
        """TC-002: base_session naming a non-existent node names both ids."""
        _write_contract(tmp_path, "c.impl")
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            self._named_base_pipeline(
                {
                    "consumer": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "ghost",
                        "input": {"upstream_output": "${nodes.sibling.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'consumer'" in message
        assert "'ghost'" in message

    def test_named_base_not_an_ancestor_refused(self, tmp_path):
        """TC-002: a base that is not an upstream ancestor names both ids."""
        _write_contract(tmp_path, "c.impl")
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "unrelated": {"type": "agent", "contract": "c.impl"},
                    "root": {"type": "agent", "contract": "c.impl"},
                    "consumer": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "unrelated",
                        "input": {"upstream_output": "${nodes.root.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'consumer'" in message
        assert "'unrelated'" in message

    def test_named_base_of_non_session_recording_type_refused(self, tmp_path):
        """TC-002: a base whose node type records no session names both ids."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"output": "stdout"},
                    },
                    "consumer": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "base",
                        "input": {"upstream_output": "${nodes.base.output}"},
                    },
                }
            ),
        )
        _write_contract(tmp_path, "c.impl")
        _write_model_mapping(tmp_path)

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'consumer'" in message
        assert "'base'" in message

    def test_concurrent_branches_sharing_one_base_refused(self, tmp_path):
        """TC-008: two fan-out branches naming one base are refused."""
        _write_contract(tmp_path, "c.impl")
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "spread": {
                        "type": "fan-out",
                        "items": ["one", "two"],
                        "input": {"upstream_output": "${nodes.base.output}"},
                    },
                    "branch_a": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "base",
                        "input": {"upstream_output": "${nodes.spread.output}"},
                    },
                    "branch_b": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "base",
                        "input": {"upstream_output": "${nodes.spread.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'base'" in message
        assert "'branch_a'" in message
        assert "'branch_b'" in message

    def test_sequential_nodes_sharing_one_base_accepted(self, tmp_path):
        """TC-008: nodes on one sequential path sharing a base are accepted."""
        _write_contract(tmp_path, "c.impl")
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, self._named_base_pipeline())

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert isinstance(config, PipelineConfig)


class TestSubpipelineBaseSession:
    """REQ-PIPELINE-079 AC-003/AC-004: cross-boundary base_session validation."""

    @staticmethod
    def _write_callee(
        tmp_path,
        name,
        *,
        session_input: str | None,
        consume: bool = True,
        inner_pipeline_base_session: bool = False,
    ):
        """Write a nested pipeline that optionally declares a ``type: session``
        input and consumes it via ``base_session: inputs.<name>``."""
        nodes: dict = {
            "step": {"type": "script", "script": "echo callee"},
        }
        body: dict = {"id": name, "nodes": nodes}
        if session_input is not None:
            body["inputs"] = {
                session_input: {
                    "type": "session",
                    "source": "caller",
                    "label": session_input,
                }
            }
            if consume:
                nodes["step"] = {
                    "type": "agent",
                    "contract": "c.impl",
                    "context": "shared",
                    "base_session": f"inputs.{session_input}",
                }
                _write_contract(tmp_path, "c.impl")
                _write_default_binding(tmp_path, {"c.impl": "c.impl"}, pipeline_id=name)
        if inner_pipeline_base_session:
            nodes["inner"] = {
                "type": "pipeline",
                "pipeline": "grandchild",
                "base_session": "step",
            }
            _write_nested_pipeline(
                tmp_path, "grandchild", {"leaf": {"type": "script", "script": "echo leaf"}}
            )
        pipeline_dir = tmp_path / ".artalized" / "pipelines"
        pipeline_dir.mkdir(parents=True, exist_ok=True)
        (pipeline_dir / f"{name}.yaml").write_text(yaml.dump({"pipeline": body}))

    def test_caller_base_session_without_callee_session_input_refused(self, tmp_path):
        """Caller declares base_session; callee declares no session input."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path, "callee", session_input=None)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "run": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "base_session": "base",
                        "input": {"seed": "${nodes.base.output}"},
                    },
                }
            ),
        )
        _write_contract(tmp_path, "c.impl")

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'run'" in message
        assert "'callee'" in message

    def test_callee_session_input_without_caller_base_session_refused(self, tmp_path):
        """Callee declares a session input; caller omits base_session."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path, "callee", session_input="parent_session")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "run": {"type": "pipeline", "pipeline": "callee"},
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'run'" in message
        assert "parent_session" in message

    def test_callee_session_input_unconsumed_refused(self, tmp_path):
        """Callee declares a session input but no node consumes it."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path, "callee", session_input="parent_session", consume=False)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "run": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "base_session": "base",
                        "input": {"seed": "${nodes.base.output}"},
                    },
                }
            ),
        )
        _write_contract(tmp_path, "c.impl")

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "parent_session" in str(exc_info.value)

    def test_base_session_inputs_reference_to_undeclared_input_refused(self, tmp_path):
        """A node names 'base_session: inputs.<name>' for an undeclared input."""
        _write_model_mapping(tmp_path)
        pipeline_dir = tmp_path / ".artalized" / "pipelines"
        pipeline_dir.mkdir(parents=True, exist_ok=True)
        (pipeline_dir / "callee.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "callee",
                        "nodes": {
                            "step": {
                                "type": "agent",
                                "contract": "c.impl",
                                "context": "shared",
                                "base_session": "inputs.ghost_session",
                            },
                        },
                    }
                }
            )
        )
        _write_contract(tmp_path, "c.impl")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "run": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "base_session": "base",
                        "input": {"seed": "${nodes.base.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'run'" in message
        assert "ghost_session" in message

    def test_one_level_bound_refused(self, tmp_path):
        """A callee with a session input may not itself hand it further down."""
        _write_model_mapping(tmp_path)
        self._write_callee(
            tmp_path,
            "callee",
            session_input="parent_session",
            inner_pipeline_base_session=True,
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "run": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "base_session": "base",
                        "input": {"seed": "${nodes.base.output}"},
                    },
                }
            ),
        )
        _write_contract(tmp_path, "c.impl")

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'inner'" in message
        assert "parent_session" in message

    def test_valid_cross_boundary_pairing_accepted(self, tmp_path):
        """A matched caller base_session / callee session input pair validates."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path, "callee", session_input="parent_session")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "run": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "base_session": "base",
                        "input": {"seed": "${nodes.base.output}"},
                    },
                }
            ),
        )
        _write_contract(tmp_path, "c.impl")

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert isinstance(config, PipelineConfig)

    def test_callee_with_no_session_input_invoked_with_no_base_session_accepted(self, tmp_path):
        """A plain nested pipeline with no session wiring on either side validates."""
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path, "callee", {"step": {"type": "script", "script": "echo ok"}}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "callee"}}),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert isinstance(config, PipelineConfig)

    def test_concurrent_pipeline_node_branches_sharing_one_base_refused(self, tmp_path):
        """AC-004: two fan-out branches, each a `pipeline` node naming the same
        base, are refused exactly like two agent-node branches -- `pipeline`
        nodes carrying a concrete `base_session` enter the same
        `declarers_by_base` ancestor check (Design Decision 6)."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path, "callee_a", session_input="parent")
        self._write_callee(tmp_path, "callee_b", session_input="parent")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "spread": {
                        "type": "fan-out",
                        "items": ["one", "two"],
                        "input": {"upstream_output": "${nodes.base.output}"},
                    },
                    "branch_a": {
                        "type": "pipeline",
                        "pipeline": "callee_a",
                        "base_session": "base",
                        "input": {"upstream_output": "${nodes.spread.output}"},
                    },
                    "branch_b": {
                        "type": "pipeline",
                        "pipeline": "callee_b",
                        "base_session": "base",
                        "input": {"upstream_output": "${nodes.spread.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'base'" in message
        assert "'branch_a'" in message
        assert "'branch_b'" in message

    def test_concurrent_mixed_agent_and_pipeline_branches_sharing_one_base_refused(self, tmp_path):
        """AC-004: one agent-node branch and one `pipeline`-node branch naming
        the same base are refused -- no pipeline-specific concurrency rule
        exists; both declarer kinds share the one ancestor check."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path, "callee", session_input="parent")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "spread": {
                        "type": "fan-out",
                        "items": ["one", "two"],
                        "input": {"upstream_output": "${nodes.base.output}"},
                    },
                    "branch_a": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "base",
                        "input": {"upstream_output": "${nodes.spread.output}"},
                    },
                    "branch_b": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "base_session": "base",
                        "input": {"upstream_output": "${nodes.spread.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'base'" in message
        assert "'branch_a'" in message
        assert "'branch_b'" in message


class TestSubpipelineBaseSessionRuntime:
    """REQ-PIPELINE-079 AC-001/AC-002/AC-005: base session threaded across the
    nested-run boundary at execution time (as opposed to
    :class:`TestSubpipelineBaseSession`, which covers startup validation)."""

    @staticmethod
    def _write_callee(tmp_path, name: str = "callee") -> None:
        """A callee pipeline declaring one ``type: session`` input, consumed by
        a shared-context node that also depends on an upstream node -- so
        ``_has_input`` is true and the dispatch loop's shared-context branch
        actually runs (a session-only dependency does not, by itself, make a
        node's ``input_map`` non-empty)."""
        _write_contract(tmp_path, "c.impl")
        _write_output_contract(tmp_path, "c.impl")
        _write_default_binding(tmp_path, {"c.impl": "c.impl"}, pipeline_id=name)
        body = {
            "id": name,
            "inputs": {
                "parent_session": {
                    "type": "session",
                    "source": "caller",
                    "label": "parent session",
                },
            },
            "nodes": {
                "seed": {
                    "type": "script",
                    "script": "echo seed",
                    "outputs": {"output": "stdout"},
                },
                "step": {
                    "type": "agent",
                    "contract": "c.impl",
                    "context": "shared",
                    "base_session": "inputs.parent_session",
                    "input": {"upstream_output": "${nodes.seed.output}"},
                },
            },
        }
        pipeline_dir = tmp_path / ".artalized" / "pipelines"
        pipeline_dir.mkdir(parents=True, exist_ok=True)
        (pipeline_dir / f"{name}.yaml").write_text(yaml.dump({"pipeline": body}))

    @staticmethod
    def _write_caller(tmp_path):
        """A caller invoking ``callee`` with ``base_session: base``."""
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "base": {"type": "agent", "contract": "c.impl"},
                    "run": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "base_session": "base",
                        "input": {"seed": "${nodes.base.output}"},
                    },
                }
            ),
        )

    def test_callee_shared_context_node_resumes_caller_handed_session(self, tmp_path):
        """AC-001: the callee's shared-context node receives the caller's
        session id, not one resolved from a node inside the callee."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path)
        pipeline_path = self._write_caller(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-parent")

        captured: dict[str, object] = {}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.id == "step":
                captured["predecessor_session_id"] = predecessor_session_id
                return "callee-out", predecessor_session_id
            if node.id == "base":
                return "base-out", "session-base"
            if node.id == "seed":
                return json.dumps({"output": f"out-{node.id}"}), None
            return f"out-{node.id}", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-parent", pipeline_path, tmp_path, store)

        assert captured["predecessor_session_id"] == "session-base"

    def test_callee_invoked_standalone_receives_no_predecessor_session(self, tmp_path):
        """AC-002: the same callee, invoked with no caller at all, is
        unaffected -- an undeclared/absent hand-down resolves to no session
        rather than raising, exactly like today's plain shared-context path."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path)
        pipeline_path = tmp_path / ".artalized" / "pipelines" / "callee.yaml"
        store = _make_store(tmp_path)
        _register(store, "callee")

        captured: dict[str, object] = {}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.id == "step":
                captured["predecessor_session_id"] = predecessor_session_id
                return "callee-out", None
            if node.id == "seed":
                return json.dumps({"output": f"out-{node.id}"}), None
            return f"out-{node.id}", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("callee", pipeline_path, tmp_path, store)

        assert captured["predecessor_session_id"] is None

    def test_callee_session_attributed_to_callee_row_caller_row_unchanged(self, tmp_path):
        """AC-005: the callee's own node-run row records the handed-down
        session id; the caller's base node-run row is unchanged (same
        session id it recorded, no extra row)."""
        _write_model_mapping(tmp_path)
        self._write_callee(tmp_path)
        pipeline_path = self._write_caller(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-parent")

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.id == "step":
                return "callee-out", predecessor_session_id
            if node.id == "base":
                return "base-out", "session-base"
            if node.id == "seed":
                return json.dumps({"output": f"out-{node.id}"}), None
            return f"out-{node.id}", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-parent", pipeline_path, tmp_path, store)

        callee_session = store.get_node_session_id(
            "pipe-parent/run", "step", run_id="pipe-parent/run"
        )
        assert callee_session == "session-base"

        caller_session = store.get_node_session_id("pipe-parent", "base", run_id="pipe-parent")
        assert caller_session == "session-base"

        conn = _sqlite3.connect(tmp_path / "state.db")
        try:
            base_row_count = conn.execute(
                "SELECT COUNT(*) FROM engine_node_executions WHERE pipeline_id = ? AND node_id = ?",
                ("pipe-parent", "base"),
            ).fetchone()[0]
        finally:
            conn.close()
        assert base_row_count == 1


# ---------------------------------------------------------------------------
# TC-006: pipeline.schema.json validates new format (AC-006)
# ---------------------------------------------------------------------------


class TestSchema:
    _SCHEMA_PATH = (
        Path(__file__).parent.parent
        / "artalized_pipeline"
        / "templates"
        / "artalized"
        / "schemas"
        / "pipeline.schema.json"
    )

    def _load_schema(self) -> dict:
        return json.loads(self._SCHEMA_PATH.read_text())

    def test_schema_accepts_mapping_form(self):
        from jsonschema import validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "test",
                "nodes": {
                    "a": {"type": "script", "script": "x.sh"},
                    "b": {
                        "type": "agent",
                        "contract": "r",
                        "input": "a.output",
                    },
                },
            }
        }

        validate(doc, schema)  # raises ValidationError on failure

    def test_schema_accepts_pipeline_pack(self):
        # Regression: the pipeline editor round-trips `pack:` (provenance badge),
        # and reference/demo pipelines declare it. The schema must accept it at
        # the pipeline level — `additionalProperties: false` previously rejected
        # `pack` because the property was missing.
        from jsonschema import validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "example-workflow",
                "pack": "artalized/reference",
                "binding_profile": "mock",
                "user_invocable": True,
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "analyse": {
                        "type": "agent",
                        "contract": "example-analyse",
                        "input": "begin.output",
                    },
                },
            }
        }

        validate(doc, schema)  # raises ValidationError on failure

    def test_schema_rejects_legacy_list_form(self):
        from jsonschema import ValidationError, validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "test",
                "nodes": [{"id": "a", "type": "script"}],
            }
        }

        with pytest.raises(ValidationError):
            validate(doc, schema)

    def test_schema_accepts_when_false_prune_and_continue(self):
        # REQ-PIPELINE-086: both enum values are accepted next to `when`.
        from jsonschema import validate

        schema = self._load_schema()
        for value in ("prune", "continue"):
            doc = {
                "pipeline": {
                    "id": "test",
                    "nodes": {
                        "a": {
                            "type": "script",
                            "script": "x.sh",
                            "when": "config.enabled",
                            "when_false": value,
                        },
                    },
                }
            }
            validate(doc, schema)  # raises ValidationError on failure

    def test_schema_rejects_when_false_bogus_value(self):
        # REQ-PIPELINE-086: only "prune" and "continue" are valid enum members.
        from jsonschema import ValidationError, validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "test",
                "nodes": {
                    "a": {
                        "type": "script",
                        "script": "x.sh",
                        "when": "config.enabled",
                        "when_false": "bogus",
                    },
                },
            }
        }

        with pytest.raises(ValidationError):
            validate(doc, schema)

    def test_schema_rejects_additional_node_properties(self):
        from jsonschema import ValidationError, validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "test",
                "nodes": {"a": {"type": "script", "script": "x", "unknown_field": "x"}},
            }
        }

        with pytest.raises(ValidationError):
            validate(doc, schema)

    def test_schema_validates_input_pattern(self):
        from jsonschema import ValidationError, validate

        schema = self._load_schema()
        doc_valid_ref = {
            "pipeline": {
                "id": "t",
                "nodes": {
                    "a": {"type": "script", "script": "x"},
                    "b": {
                        "type": "script",
                        "script": "x",
                        "input": "a.output",
                    },
                },
            }
        }
        validate(doc_valid_ref, schema)

        doc_invalid_input = {
            "pipeline": {
                "id": "t",
                "nodes": {"a": {"type": "script", "script": "x", "input": "a.b.c"}},
            }
        }
        with pytest.raises(ValidationError):
            validate(doc_invalid_input, schema)

    def test_schema_accepts_qualified_skill_reference(self):
        from jsonschema import validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "t",
                "nodes": {
                    "impl": {
                        "type": "agent",
                        "contract": "acme:implement",
                    }
                },
            }
        }

        validate(doc, schema)

    def test_schema_accepts_bare_skill_reference(self):
        from jsonschema import validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "t",
                "nodes": {"impl": {"type": "agent", "contract": "acme.review"}},
            }
        }

        validate(doc, schema)

    def test_schema_rejects_malformed_skill_reference(self):
        from jsonschema import ValidationError, validate

        schema = self._load_schema()
        # Double colon: not allowed.
        doc = {
            "pipeline": {
                "id": "t",
                "nodes": {
                    "impl": {
                        "type": "agent",
                        "contract": "pack:node:extra",
                    }
                },
            }
        }

        with pytest.raises(ValidationError):
            validate(doc, schema)

    # REQ-UI-023 AC-006 amendment (Arch #1): the schema must accept the
    # REQ-PIPELINE-028 input_map form. Without this branch the demo's
    # `input: {upstream_output: "${nodes.X.output}"}` style YAML is
    # rejected at write time by the server, even though the engine
    # itself emits exactly this form.
    def test_schema_accepts_input_map_form_for_non_hitl_nodes(self):
        from jsonschema import validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "t",
                "nodes": {
                    "src": {"type": "script", "script": "x.sh"},
                    "sink": {
                        "type": "agent",
                        "contract": "noop",
                        "input": {"upstream_output": "${nodes.src.output}"},
                    },
                },
            }
        }

        validate(doc, schema)  # raises on failure

    def test_schema_accepts_multi_param_input_map(self):
        from jsonschema import validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "t",
                "nodes": {
                    "src": {"type": "script", "script": "x.sh"},
                    "ctx": {"type": "script", "script": "y.sh"},
                    "sink": {
                        "type": "agent",
                        "contract": "noop",
                        "input": {
                            "upstream_output": "${nodes.src.output}",
                            "context": "${nodes.ctx.output}",
                        },
                    },
                },
            }
        }

        validate(doc, schema)

    def test_schema_admits_an_injected_bare_string_key_as_a_literal_param(self):
        # An input_map that ALSO carries a bare-string `from` key is the
        # corruption surface that prompted REQ-UI-023 AC-006 -- the editor's
        # old serializer injected `from` into the demo's `{upstream_output:
        # ...}` map. The schema used to reject it through the value pattern;
        # since input values that are not expressions are literals the engine
        # passes through (REQ-PIPELINE-028 AC-007), the shape now validates as
        # a literal param named `from`, and the guard against injecting it is
        # the serializer's own (AC-006 b), not the schema's.
        from jsonschema import validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "t",
                "nodes": {
                    "src": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "sink": {
                        "type": "agent",
                        "contract": "noop",
                        "input": {
                            "upstream_output": "${nodes.src.output}",
                            "from": "src.output",
                        },
                    },
                },
            }
        }

        validate(doc, schema)

    def test_schema_rejects_a_malformed_expression_input_map_value(self):
        # A bare string such as `src.output` is a literal (see the test above),
        # so what the value pattern still guards is the expression grammar: a
        # `${...}` whose scope the resolver does not know is refused up front
        # rather than failing at registration.
        from jsonschema import ValidationError, validate

        schema = self._load_schema()
        doc = {
            "pipeline": {
                "id": "t",
                "nodes": {
                    "src": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "sink": {
                        "type": "agent",
                        "contract": "noop",
                        "input": {"upstream_output": "${src.output}"},
                    },
                },
            }
        }

        with pytest.raises(ValidationError):
            validate(doc, schema)


# ---------------------------------------------------------------------------
# REQ-PIPELINE-011: Per-pipeline scoped context file (convention-based)
# ---------------------------------------------------------------------------


class TestPipelineContextFile:
    """The engine discovers ``<pipeline>.context.md`` next to the pipeline YAML
    by convention, loads its contents onto ``PipelineConfig.pipeline_context``,
    and fails at startup when the sibling file exists but is unreadable.
    """

    def _minimal_nodes(self) -> dict:
        return {"run": {"type": "agent", "contract": "acme.review"}}

    def test_sibling_context_file_populates_pipeline_context(self, tmp_path):
        # AC-001: convention-based discovery by filename pairing.
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(self._minimal_nodes()))
        context_body = "Project: artalized\n\nVocabulary: node, contract, workflow.\n"
        (tmp_path / "pipeline.context.md").write_text(context_body)

        config = load_pipeline_config(pipeline_path)

        assert config.pipeline_context == context_body

    def test_absent_sibling_file_leaves_pipeline_context_none(self, tmp_path):
        # AC-007: no sibling file means no pipeline-level context is injected.
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(self._minimal_nodes()))

        config = load_pipeline_config(pipeline_path)

        assert config.pipeline_context is None

    def test_sibling_file_matched_by_pipeline_stem_not_fixed_name(self, tmp_path):
        # Discovery is stem-based: development.yaml -> development.context.md,
        # brainstorm.yaml -> brainstorm.context.md. A sibling named after a
        # different stem must NOT be picked up.
        pipeline_path = tmp_path / "development.yaml"
        pipeline_path.write_text(yaml.dump(_minimal_pipeline(self._minimal_nodes())))
        (tmp_path / "development.context.md").write_text("dev scope")
        (tmp_path / "brainstorm.context.md").write_text("brainstorm scope")

        config = load_pipeline_config(pipeline_path)

        assert config.pipeline_context == "dev scope"

    def test_two_pipelines_each_load_their_own_sibling(self, tmp_path):
        # AC-006 architectural isolation: each pipeline loads its own sibling
        # context. Nested pipelines cannot inherit because discovery is scoped
        # to the pipeline YAML's own directory + stem.
        parent_dir = tmp_path / "parent"
        nested_dir = tmp_path / "nested"
        parent_dir.mkdir()
        nested_dir.mkdir()

        parent_yaml = parent_dir / "parent.yaml"
        nested_yaml = nested_dir / "nested.yaml"
        parent_yaml.write_text(yaml.dump(_minimal_pipeline(self._minimal_nodes())))
        nested_yaml.write_text(yaml.dump(_minimal_pipeline(self._minimal_nodes())))
        (parent_dir / "parent.context.md").write_text("parent context")
        (nested_dir / "nested.context.md").write_text("nested context")

        parent_config = load_pipeline_config(parent_yaml)
        nested_config = load_pipeline_config(nested_yaml)

        assert parent_config.pipeline_context == "parent context"
        assert nested_config.pipeline_context == "nested context"

    def test_nested_pipeline_without_sibling_does_not_inherit_parent(self, tmp_path):
        # AC-006: a nested pipeline without its own sibling file receives no
        # pipeline-level context, even if a parent pipeline in an ancestor
        # directory has one.
        parent_dir = tmp_path
        nested_dir = tmp_path / "nested"
        nested_dir.mkdir()

        parent_yaml = parent_dir / "parent.yaml"
        nested_yaml = nested_dir / "nested.yaml"
        parent_yaml.write_text(yaml.dump(_minimal_pipeline(self._minimal_nodes())))
        nested_yaml.write_text(yaml.dump(_minimal_pipeline(self._minimal_nodes())))
        (parent_dir / "parent.context.md").write_text("parent scope")

        nested_config = load_pipeline_config(nested_yaml)

        assert nested_config.pipeline_context is None

    def test_unreadable_sibling_file_raises_startup_error(self, tmp_path):
        # AC-008: sibling file exists but is unreadable -> Fail Fast at Startup.
        import os

        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(self._minimal_nodes()))
        context_path = tmp_path / "pipeline.context.md"
        context_path.write_text("secret")
        os.chmod(context_path, 0o000)

        try:
            with pytest.raises(PipelineStartupError) as excinfo:
                load_pipeline_config(pipeline_path)
            msg = str(excinfo.value)
            assert "test-pipeline" in msg
            assert "pipeline.context.md" in msg
        finally:
            os.chmod(context_path, 0o644)

    def test_empty_sibling_file_yields_empty_string_not_none(self, tmp_path):
        # An empty context file is still "present" — distinguishable from
        # absent. The caller (runner) can decide whether to inject an empty
        # string; the load step simply reports what is there.
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(self._minimal_nodes()))
        (tmp_path / "pipeline.context.md").write_text("")

        config = load_pipeline_config(pipeline_path)

        assert config.pipeline_context == ""

    def test_large_sibling_file_is_accepted_without_cap(self, tmp_path):
        # AC-009: the engine imposes no hard size cap; token-budget handling
        # is deferred to the AI tool CLI.
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(self._minimal_nodes()))
        big_body = "line\n" * 50_000  # ~250 KB
        (tmp_path / "pipeline.context.md").write_text(big_body)

        config = load_pipeline_config(pipeline_path)

        assert config.pipeline_context == big_body


# ---------------------------------------------------------------------------
# REQ-PIPELINE-006: start node parsing and validation
# ---------------------------------------------------------------------------


def _start_pipeline(branch: str = "main", **start_fields) -> dict:
    node: dict = {"type": "start", "run_lane": branch}
    node.update(start_fields)
    return _minimal_pipeline({"trigger": node})


class TestStartNodeParsing:
    """TC-001: start node schema and field parsing (AC-001)."""

    def test_parses_minimal_start_node(self, tmp_path):
        path = _write_pipeline(tmp_path, _start_pipeline())
        config = load_pipeline_config(path)
        node = config.nodes[0]
        assert node.type == NodeType.START
        assert node.start_config is not None
        assert node.start_config.run_lane == "main"
        assert node.start_config.max_concurrent_runs == 1
        assert node.start_config.on_cap_reached == "queue"

    def test_parses_full_start_node(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _start_pipeline("ci", max_concurrent_runs=3, on_cap_reached="cancel_oldest"),
        )
        config = load_pipeline_config(path)
        cfg = config.nodes[0].start_config
        assert cfg.run_lane == "ci"
        assert cfg.max_concurrent_runs == 3
        assert cfg.on_cap_reached == "cancel_oldest"

    def test_missing_branch_raises(self, tmp_path):
        path = _write_pipeline(tmp_path, _minimal_pipeline({"trigger": {"type": "start"}}))
        with pytest.raises(PipelineStartupError, match="'start' node requires a non-empty"):
            load_pipeline_config(path)

    def test_empty_branch_raises(self, tmp_path):
        path = _write_pipeline(
            tmp_path, _minimal_pipeline({"trigger": {"type": "start", "run_lane": "  "}})
        )
        with pytest.raises(PipelineStartupError, match="'start' node requires a non-empty"):
            load_pipeline_config(path)

    def test_invalid_max_concurrent_runs_raises(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _start_pipeline("main", max_concurrent_runs=0),
        )
        with pytest.raises(PipelineStartupError, match="max_concurrent_runs.*positive integer"):
            load_pipeline_config(path)

    def test_boolean_max_concurrent_runs_raises(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _start_pipeline("main", max_concurrent_runs=True),
        )
        with pytest.raises(PipelineStartupError, match="max_concurrent_runs.*positive integer"):
            load_pipeline_config(path)

    def test_boolean_watch_max_concurrent_runs_raises(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "watch",
                        "run_lane": "guard",
                        "max_concurrent_runs": True,
                        "condition": {"type": "git.commit"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="max_concurrent_runs.*positive integer"):
            load_pipeline_config(path)

    def test_invalid_on_cap_reached_raises(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _start_pipeline("main", on_cap_reached="explode"),
        )
        with pytest.raises(PipelineStartupError, match="on_cap_reached.*must be one of"):
            load_pipeline_config(path)

    def test_start_node_with_input_rejected_at_validation(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "other": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "trigger": {
                        "type": "start",
                        "run_lane": "main",
                        "input": {"upstream_output": "${nodes.other.output}"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="must not declare 'input'"):
            validate_pipeline_startup(tmp_path, path)


class TestStartNodeInputRejectionRegression:
    """TC-003/TC-004: schema rejects ``input`` on start nodes.

    Locks the existing engine-side rejection against regression. Rejection is
    enforced at a single canonical site — the parse-time guard in
    ``_parse_node`` — which fails fast before any start node is constructed.
    Both public entry points surface it: ``load_pipeline_config`` (the parse
    layer) and ``validate_pipeline_startup`` (full startup validation, which
    parses first). A clean start node registers; a start node carrying
    ``input`` is rejected through each entry point with the standard
    ``field=input`` envelope naming the offending node by its short id.
    """

    def test_clean_start_node_registers(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"entrypoint": {"type": "start", "run_lane": "main"}}),
        )
        config = load_pipeline_config(path)
        assert config.nodes[0].type == NodeType.START
        assert config.nodes[0].input_map == {}

    def test_start_input_rejected_at_load_names_field_and_node_id(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entrypoint": {
                        "type": "start",
                        "run_lane": "main",
                        "input": {"upstream": "${nodes.other.output}"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(path)
        message = str(exc_info.value)
        assert "field=input" in message
        assert "'entrypoint'" in message

    def test_start_input_rejected_via_validate_pipeline_startup_names_field_and_node_id(
        self, tmp_path
    ):
        # validate_pipeline_startup parses via load_pipeline_config first, so the
        # rejection surfaces at the same canonical parse-time guard; this locks
        # the envelope at the full-startup public entry point.
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "other": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "entrypoint": {
                        "type": "start",
                        "run_lane": "main",
                        "input": {"upstream": "${nodes.other.output}"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, path)
        message = str(exc_info.value)
        assert "field=input" in message
        assert "'entrypoint'" in message


class TestRunLaneHardCutover:
    """Hard-cutover rename of the start/watch ``branch`` property to ``run_lane``.

    Covers AC-002 (``branch`` rejected at registration with the standard error
    envelope ``field=branch``), AC-003 (the run-lane name persists in the state
    DB and existing rows stay readable across a store reopen with no migration),
    and AC-003a (the per-run-lane ``branch_id`` UUID identity is a concern
    distinct from the human-facing run-lane name).
    """

    def test_start_node_accepts_run_lane(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"trigger": {"type": "start", "run_lane": "release"}}),
        )
        config = load_pipeline_config(path)
        assert config.nodes[0].start_config.run_lane == "release"

    def test_entry_point_watch_accepts_run_lane(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "watch",
                        "run_lane": "release",
                        "condition": {"type": "git.commit"},
                    }
                }
            ),
        )
        config = load_pipeline_config(path)
        assert config.nodes[0].watch_config.run_lane == "release"

    def test_start_node_rejects_branch_at_registration(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"trigger": {"type": "start", "branch": "main"}}),
        )
        with pytest.raises(
            PipelineStartupError,
            match=r"branch was renamed to run_lane \(field=branch\)",
        ):
            load_pipeline_config(path)

    def test_watch_node_rejects_branch_at_registration(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "watch",
                        "branch": "main",
                        "condition": {"type": "git.commit"},
                    }
                }
            ),
        )
        with pytest.raises(
            PipelineStartupError,
            match=r"branch was renamed to run_lane \(field=branch\)",
        ):
            load_pipeline_config(path)

    def test_run_lane_persists_and_existing_rows_read_back(self, tmp_path):
        # AC-003: activating a start node seeds the run-lane row from the parsed
        # ``run_lane``; reopening the state DB reads it back with no migration.
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"trigger": {"type": "start", "run_lane": "release"}}),
        )
        config = load_pipeline_config(path)
        identity_store = _make_identity_store(tmp_path)
        run = activate_start_node(
            config=config,
            start_node=config.nodes[0],
            identity_store=identity_store,
            trigger_source=TriggerSource.API,
            dag_snapshot_id="snap-run-lane",
        )
        assert run is not None

        reopened = IdentityStore(tmp_path / "identity.db")
        seeded = reopened.get_branch(config.id, "release")
        assert seeded is not None
        assert seeded["branch_name"] == "release"
        assert reopened.get_run(run["id"]) is not None

    def test_branch_id_identity_is_distinct_from_run_lane_name(self, tmp_path):
        # AC-003a: the per-run-lane ``branch_id`` is a UUID identity, never the
        # human-facing run-lane name.
        identity_store = _make_identity_store(tmp_path)
        lane = identity_store.get_or_create_branch("pipe-id", "release")
        assert lane["branch_name"] == "release"
        assert lane["id"] != "release"
        uuid.UUID(lane["id"])  # branch_id is a valid UUID
        uuid.UUID(new_branch_id())  # freshly minted identities are UUIDs too


class TestValidateStartNodesDuplicateBranch:
    """TC-005: startup failure on duplicate run_lane names (AC-005)."""

    def test_duplicate_branch_names_raises(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "trigger_a": {"type": "start", "run_lane": "main"},
                    "trigger_b": {"type": "start", "run_lane": "main"},
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="duplicate 'run_lane' name 'main'"):
            validate_pipeline_startup(tmp_path, path)

    def test_distinct_branch_names_accepted(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "trigger_a": {"type": "start", "run_lane": "alpha"},
                    "trigger_b": {"type": "start", "run_lane": "beta"},
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, path)
        assert len(config.nodes) == 2

    def test_single_start_node_accepted(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(tmp_path, _start_pipeline())
        config = validate_pipeline_startup(tmp_path, path)
        assert config.nodes[0].start_config.run_lane == "main"

    def test_duplicate_branch_across_start_and_watch_raises(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "trigger": {"type": "start", "run_lane": "main"},
                    "gate": {
                        "type": "watch",
                        "run_lane": "main",
                        "condition": {"type": "git.commit"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="duplicate 'run_lane' name 'main'"):
            validate_pipeline_startup(tmp_path, path)

    def test_duplicate_branch_across_two_watch_nodes_raises(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate_a": {
                        "type": "watch",
                        "run_lane": "main",
                        "condition": {"type": "git.commit"},
                    },
                    "gate_b": {
                        "type": "watch",
                        "run_lane": "main",
                        "condition": {"type": "git.pr_opened"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="duplicate 'run_lane' name 'main'"):
            validate_pipeline_startup(tmp_path, path)


# ---------------------------------------------------------------------------
# REQ-PIPELINE-006: activate_start_node — concurrency enforcement (AC-002/003)
# ---------------------------------------------------------------------------


_make_identity_store = h.make_identity_store


def _make_start_config(
    branch: str = "main", max_runs: int = 1, policy: str = "queue"
) -> PipelineNode:
    return PipelineNode(
        id="trigger",
        type=NodeType.START,
        start_config=StartNodeConfig(
            run_lane=branch, max_concurrent_runs=max_runs, on_cap_reached=policy
        ),
    )


def _make_config(pipeline_id: str = "pipe") -> PipelineConfig:
    return PipelineConfig(id=pipeline_id, ai_tool="claude", nodes=[])


class TestActivateStartNodeUnderCap:
    """TC-002: activation succeeds when under max_concurrent_runs."""

    def test_returns_running_run(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(max_runs=2)
        config = _make_config()
        run = activate_start_node(config, node, store, TriggerSource.API)
        assert run is not None
        assert run["status"] == RunStatus.RUNNING.value

    def test_branch_record_created(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config()
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        branch = store.get_branch(config.id, "main")
        assert branch is not None
        assert branch["max_concurrent_runs"] == 1

    def test_second_activation_respects_cap(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(max_runs=1, policy="drop")
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        second = activate_start_node(config, node, store, TriggerSource.API)
        assert second is None


class TestActivateStartNodeDropPolicy:
    """TC-003a: drop policy discards activation when cap is reached (AC-003)."""

    def test_drop_returns_none_at_cap(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(policy="drop")
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        result = activate_start_node(config, node, store, TriggerSource.API)
        assert result is None

    def test_drop_does_not_create_run_record(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(policy="drop")
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        activate_start_node(config, node, store, TriggerSource.API)
        branch = store.get_branch(config.id, "main")
        runs = store.list_runs_for_branch(branch["id"])
        assert len(runs) == 1


class TestActivateStartNodeQueuePolicy:
    """TC-003b: queue policy creates pending run when cap is reached (AC-003)."""

    def test_queue_returns_pending_run(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(policy="queue")
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        queued = activate_start_node(config, node, store, TriggerSource.API)
        assert queued is not None
        assert queued["status"] == RunStatus.PENDING.value

    def test_queue_creates_run_record(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(policy="queue")
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        activate_start_node(config, node, store, TriggerSource.API)
        branch = store.get_branch(config.id, "main")
        runs = store.list_runs_for_branch(branch["id"])
        assert len(runs) == 2
        statuses = {r["status"] for r in runs}
        assert RunStatus.RUNNING.value in statuses
        assert RunStatus.PENDING.value in statuses


class TestActivateStartNodeCancelOldestPolicy:
    """TC-003c: cancel_oldest cancels oldest active run and proceeds (AC-003)."""

    def test_cancel_oldest_returns_running_run(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(policy="cancel_oldest")
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        new_run = activate_start_node(config, node, store, TriggerSource.API)
        assert new_run is not None
        assert new_run["status"] == RunStatus.RUNNING.value

    def test_cancel_oldest_cancels_previous_run(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(policy="cancel_oldest")
        config = _make_config()
        first = activate_start_node(config, node, store, TriggerSource.API)
        activate_start_node(config, node, store, TriggerSource.API)
        updated_first = store.get_run(first["id"])
        assert updated_first["status"] == RunStatus.CANCELLED.value

    def test_cancel_oldest_only_one_running_at_a_time(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_start_config(policy="cancel_oldest")
        config = _make_config()
        activate_start_node(config, node, store, TriggerSource.API)
        activate_start_node(config, node, store, TriggerSource.API)
        activate_start_node(config, node, store, TriggerSource.API)
        assert store.count_active_runs(store.get_branch(config.id, "main")["id"]) == 1


# ---------------------------------------------------------------------------
# REQ-PIPELINE-007: watch node — parsing (AC-001, AC-002)
# ---------------------------------------------------------------------------


def _watch_pipeline(
    branch: str = "main",
    condition: dict | None = None,
    mid_pipeline: bool = False,
    **watch_fields,
) -> dict:
    """Build a minimal pipeline dict with a watch node."""
    cond = condition or {"type": "git.commit"}
    node: dict = {"type": "watch", "condition": cond}
    if branch:
        node["run_lane"] = branch
    node.update(watch_fields)
    if mid_pipeline:
        nodes = {
            "upstream": {"type": "script", "script": "echo ok", "outputs": {"output": "stdout"}},
            "gate": dict(node, input={"upstream_output": "${nodes.upstream.output}"}),
        }
    else:
        nodes = {"gate": node}
    return _minimal_pipeline(nodes)


class TestWatchNodeParsing:
    """TC-001: watch node schema — inherits start node properties (AC-001)."""

    def test_parses_minimal_entry_point_watch(self, tmp_path):
        path = _write_pipeline(tmp_path, _watch_pipeline())
        config = load_pipeline_config(path)
        node = next(n for n in config.nodes if n.id == "gate")
        assert node.type == NodeType.WATCH
        assert node.watch_config is not None
        assert node.watch_config.run_lane == "main"
        assert node.watch_config.max_concurrent_runs == 1
        assert node.watch_config.on_cap_reached == "queue"

    def test_parses_full_branch_cap_fields(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _watch_pipeline(
                branch="ci",
                max_concurrent_runs=3,
                on_cap_reached="cancel_oldest",
            ),
        )
        config = load_pipeline_config(path)
        cfg = next(n for n in config.nodes if n.id == "gate").watch_config
        assert cfg.run_lane == "ci"
        assert cfg.max_concurrent_runs == 3
        assert cfg.on_cap_reached == "cancel_oldest"

    def test_invalid_max_concurrent_runs_raises(self, tmp_path):
        path = _write_pipeline(tmp_path, _watch_pipeline(max_concurrent_runs=0))
        with pytest.raises(PipelineStartupError, match="max_concurrent_runs.*positive integer"):
            load_pipeline_config(path)

    def test_invalid_on_cap_reached_raises(self, tmp_path):
        path = _write_pipeline(tmp_path, _watch_pipeline(on_cap_reached="explode"))
        with pytest.raises(PipelineStartupError, match="on_cap_reached.*must be one of"):
            load_pipeline_config(path)

    def test_missing_condition_raises(self, tmp_path):
        path = _write_pipeline(tmp_path, _minimal_pipeline({"gate": {"type": "watch"}}))
        with pytest.raises(PipelineStartupError, match="requires a 'condition' mapping"):
            load_pipeline_config(path)

    def test_condition_missing_type_raises(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _watch_pipeline(condition={"path": "src/**/*.py"}),
        )
        with pytest.raises(PipelineStartupError, match="condition.type.*non-empty"):
            load_pipeline_config(path)

    def test_mid_pipeline_watch_with_branch_passes(self, tmp_path):
        path = _write_pipeline(tmp_path, _watch_pipeline(mid_pipeline=True, branch="watchdog"))
        config = load_pipeline_config(path)
        gate = next(n for n in config.nodes if n.id == "gate")
        assert gate.watch_config is not None
        assert gate.watch_config.run_lane == "watchdog"
        assert bool(gate.input_map)


class TestWatchNodeConditionTypes:
    """TC-002: watch node condition types accepted (AC-002)."""

    def test_git_commit_accepted(self, tmp_path):
        path = _write_pipeline(tmp_path, _watch_pipeline(condition={"type": "git.commit"}))
        config = load_pipeline_config(path)
        cond = next(n for n in config.nodes if n.id == "gate").watch_config.condition
        assert cond.type == "git.commit"

    def test_git_pr_review_with_events(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _watch_pipeline(
                condition={"type": "git.pr_review", "events": ["approved", "changes_requested"]}
            ),
        )
        config = load_pipeline_config(path)
        cond = next(n for n in config.nodes if n.id == "gate").watch_config.condition
        assert cond.type == "git.pr_review"
        assert cond.events == ["approved", "changes_requested"]

    def test_git_pr_opened_accepted(self, tmp_path):
        path = _write_pipeline(tmp_path, _watch_pipeline(condition={"type": "git.pr_opened"}))
        config = load_pipeline_config(path)
        cond = next(n for n in config.nodes if n.id == "gate").watch_config.condition
        assert cond.type == "git.pr_opened"

    def test_fs_change_with_path(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _watch_pipeline(condition={"type": "fs.change", "path": "src/**/*.py"}),
        )
        config = load_pipeline_config(path)
        cond = next(n for n in config.nodes if n.id == "gate").watch_config.condition
        assert cond.type == "fs.change"
        assert cond.path == "src/**/*.py"

    def test_schedule_with_cron(self, tmp_path):
        path = _write_pipeline(
            tmp_path,
            _watch_pipeline(condition={"type": "schedule", "cron": "0 9 * * 1-5"}),
        )
        config = load_pipeline_config(path)
        cond = next(n for n in config.nodes if n.id == "gate").watch_config.condition
        assert cond.type == "schedule"
        assert cond.cron == "0 9 * * 1-5"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-007: watch node — startup validation (AC-005)
# ---------------------------------------------------------------------------


class TestWatchNodeConditionValidation:
    """TC-005: engine fails at startup for unrecognised condition type (AC-005)."""

    def test_unknown_condition_type_fails_at_startup(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _watch_pipeline(condition={"type": "http.webhook"}),
        )
        with pytest.raises(
            PipelineStartupError, match="unrecognised condition type 'http.webhook'"
        ):
            validate_pipeline_startup(tmp_path, path)

    def test_entry_point_watch_without_branch_fails(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"gate": {"type": "watch", "condition": {"type": "git.commit"}}}),
        )
        with pytest.raises(
            PipelineStartupError, match="entry-point 'watch' node requires 'run_lane'"
        ):
            validate_pipeline_startup(tmp_path, path)

    def test_valid_watch_node_passes_startup(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(tmp_path, _watch_pipeline())
        config = validate_pipeline_startup(tmp_path, path)
        assert any(n.type == NodeType.WATCH for n in config.nodes)

    def test_all_five_condition_types_pass_startup(self, tmp_path):
        _write_model_mapping(tmp_path)
        for ctype in ["git.commit", "git.pr_review", "git.pr_opened", "fs.change", "schedule"]:
            path = _write_pipeline(tmp_path, _watch_pipeline(condition={"type": ctype}))
            config = validate_pipeline_startup(tmp_path, path)
            assert any(n.type == NodeType.WATCH for n in config.nodes)

    def test_activatable_watch_without_branch_fails_at_startup(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(tmp_path, _watch_pipeline(mid_pipeline=True, branch=""))
        with pytest.raises(
            PipelineStartupError, match="activatable 'watch' node requires 'run_lane'"
        ):
            validate_pipeline_startup(tmp_path, path)

    def test_activatable_watch_with_branch_passes_startup(self, tmp_path):
        _write_model_mapping(tmp_path)
        path = _write_pipeline(tmp_path, _watch_pipeline(mid_pipeline=True, branch="watchdog"))
        config = validate_pipeline_startup(tmp_path, path)
        gate = next(n for n in config.nodes if n.id == "gate")
        assert gate.watch_config.run_lane == "watchdog"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-007: activate_watch_node — branch run creation (AC-003)
# ---------------------------------------------------------------------------


def _make_watch_node(
    branch: str = "main",
    max_runs: int = 1,
    policy: str = "queue",
    ctype: str = "git.commit",
) -> PipelineNode:
    return PipelineNode(
        id="gate",
        type=NodeType.WATCH,
        watch_config=WatchNodeConfig(
            condition=WatchCondition(type=ctype),
            run_lane=branch,
            max_concurrent_runs=max_runs,
            on_cap_reached=policy,
        ),
    )


class TestActivateWatchNode:
    """TC-003: condition fires — new branch run created (AC-003)."""

    def test_returns_running_run(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_watch_node()
        config = _make_config()
        run = activate_watch_node(config, node, store)
        assert run is not None
        assert run["status"] == RunStatus.RUNNING.value

    def test_trigger_source_is_watch_event(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_watch_node()
        config = _make_config()
        run = activate_watch_node(config, node, store)
        assert run["trigger_source"] == TriggerSource.WATCH_EVENT.value

    def test_branch_record_created(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_watch_node()
        config = _make_config()
        activate_watch_node(config, node, store)
        branch = store.get_branch(config.id, "main")
        assert branch is not None
        assert branch["max_concurrent_runs"] == 1

    def test_parent_run_id_stored(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_watch_node()
        config = _make_config()
        parent = activate_watch_node(config, node, store)
        child = activate_watch_node(
            config,
            _make_watch_node(branch="child"),
            store,
            parent_run_id=parent["id"],
        )
        assert child is not None
        assert child["parent_run_id"] == parent["id"]

    def test_drop_policy_returns_none_at_cap(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_watch_node(policy="drop")
        config = _make_config()
        activate_watch_node(config, node, store)
        result = activate_watch_node(config, node, store)
        assert result is None

    def test_queue_policy_returns_pending_at_cap(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_watch_node(policy="queue")
        config = _make_config()
        activate_watch_node(config, node, store)
        queued = activate_watch_node(config, node, store)
        assert queued is not None
        assert queued["status"] == RunStatus.PENDING.value

    def test_cancel_oldest_policy_cancels_and_creates(self, tmp_path):
        store = _make_identity_store(tmp_path)
        node = _make_watch_node(policy="cancel_oldest")
        config = _make_config()
        first = activate_watch_node(config, node, store)
        second = activate_watch_node(config, node, store)
        assert second is not None
        assert second["status"] == RunStatus.RUNNING.value
        updated_first = store.get_run(first["id"])
        assert updated_first["status"] == RunStatus.CANCELLED.value


# ---------------------------------------------------------------------------
# TestPrefabResolution (REQ-PLATFORM-006)
# ---------------------------------------------------------------------------


def _write_pack_node_yaml(workspace: Path, pack: str, node: str, content: str | dict) -> None:
    node_dir = workspace / ".artalized" / "packs" / pack / "nodes" / node
    node_dir.mkdir(parents=True, exist_ok=True)
    if isinstance(content, dict):
        content = yaml.dump(content)
    (node_dir / "node.yaml").write_text(content)


def _pipeline_with_prefab_node(node_id: str, prefab_ref: str, **overrides) -> dict:
    node = {"prefab": prefab_ref}
    node.update(overrides)
    return {"pipeline": {"id": "test", "nodes": {node_id: node}}}


class TestPrefabResolution:
    """TC-003: prefab reference resolves type and fields from node.yaml."""

    def test_prefab_type_inherited_from_definition(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(
            tmp_path, "mypak", "build", {"type": "script", "script": "make build"}
        )
        pipeline_path = _write_pipeline(
            tmp_path, _pipeline_with_prefab_node("build_node", "mypak:build")
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        node = config.nodes[0]
        assert node.type == NodeType.SCRIPT
        assert node.script == "make build"

    def test_prefab_model_inherited(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(
            tmp_path,
            "mypak",
            "llm-node",
            {"type": "agent", "model": "sonnet", "contract": "mypak:llm-node"},
        )
        _write_pack_contract(tmp_path, "mypak", "llm-node")
        pipeline_path = _write_pipeline(
            tmp_path, _pipeline_with_prefab_node("run", "mypak:llm-node")
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert config.nodes[0].model == "sonnet"

    def test_prefab_field_is_not_a_node_type(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(tmp_path, "mypak", "build", {"type": "script", "script": "make"})
        pipeline_path = _write_pipeline(
            tmp_path, _pipeline_with_prefab_node("build_node", "mypak:build")
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert (
            config.nodes[0].type != NodeType("prefab")
            if "prefab" in {t.value for t in NodeType}
            else True
        )
        assert config.nodes[0].type == NodeType.SCRIPT


def _write_pack_contract(workspace: Path, pack: str, node: str, data: dict | None = None) -> None:
    node_dir = workspace / ".artalized" / "packs" / pack / "nodes" / node
    node_dir.mkdir(parents=True, exist_ok=True)
    (node_dir / "contract.json").write_text(json.dumps(data or {}))


class TestPrefabOverrides:
    """TC-004: per-instance field overrides work with shallow merge."""

    def test_instance_command_overrides_prefab_command(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(
            tmp_path, "mypak", "build", {"type": "script", "script": "npm run build"}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("prod_build", "mypak:build", script="npm run build --prod"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert config.nodes[0].script == "npm run build --prod"

    def test_unspecified_fields_inherit_from_prefab(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(
            tmp_path, "mypak", "build", {"type": "script", "script": "make", "model": "sonnet"}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("node1", "mypak:build"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        node = config.nodes[0]
        assert node.script == "make"
        assert node.model == "sonnet"

    def test_instance_model_overrides_prefab_model(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(
            tmp_path, "mypak", "build", {"type": "script", "script": "make", "model": "sonnet"}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("node1", "mypak:build", model="haiku"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert config.nodes[0].model == "haiku"

    def test_two_instances_same_prefab_independent_overrides(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(
            tmp_path, "mypak", "build", {"type": "script", "script": "npm run build"}
        )
        pipeline_cfg = {
            "pipeline": {
                "id": "test",
                "nodes": {
                    "build_ci": {"prefab": "mypak:build"},
                    "build_prod": {"prefab": "mypak:build", "script": "npm run build --prod"},
                },
            }
        }
        pipeline_path = _write_pipeline(tmp_path, pipeline_cfg)

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        node_map = {n.id: n for n in config.nodes}
        assert node_map["build_ci"].script == "npm run build"
        assert node_map["build_prod"].script == "npm run build --prod"


class TestPrefabPropagation:
    """TC-005: updating a prefab node.yaml propagates to all instances on next parse."""

    def test_updated_prefab_field_reflected_on_reload(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(tmp_path, "mypak", "build", {"type": "script", "script": "make dev"})
        pipeline_cfg = {
            "pipeline": {
                "id": "test",
                "nodes": {
                    "instance_a": {"prefab": "mypak:build"},
                    "instance_b": {"prefab": "mypak:build"},
                },
            }
        }
        pipeline_path = _write_pipeline(tmp_path, pipeline_cfg)

        first_config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)
        assert all(n.script == "make dev" for n in first_config.nodes)

        _write_pack_node_yaml(tmp_path, "mypak", "build", {"type": "script", "script": "make prod"})
        second_config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert all(n.script == "make prod" for n in second_config.nodes)


class TestPrefabStartupValidation:
    """TC-006: engine startup fails fast when a prefab is absent."""

    def test_missing_prefab_raises_startup_error(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "mypak:nonexistent"),
        )

        with pytest.raises(PipelineStartupError, match="nonexistent"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_missing_prefab_error_names_node_id(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "mypak:nonexistent"),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "nonexistent" in str(exc_info.value)

    def test_bare_prefab_reference_rejected(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "nonexistent-bare"),
        )

        with pytest.raises(PipelineStartupError, match="qualified"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_malformed_prefab_reference_rejected(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "a:b:c"),
        )

        with pytest.raises(PipelineStartupError):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestPackScoping:
    """TC-007: cross-pack prefab references resolve to absent paths and fail."""

    def test_wrong_pack_reference_fails(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(tmp_path, "pack_a", "build", {"type": "script", "script": "make"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "pack_b:build"),
        )

        with pytest.raises(PipelineStartupError, match="not found"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_correct_pack_reference_succeeds(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_pack_node_yaml(tmp_path, "pack_a", "build", {"type": "script", "script": "make"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "pack_a:build"),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.nodes[0].script == "make"


# ---------------------------------------------------------------------------
# Helpers for extended node tests
# ---------------------------------------------------------------------------


def _write_extended_node_yaml(workspace: Path, node: str, content: str | dict) -> None:
    node_dir = workspace / ".artalized" / "extended" / "nodes" / node
    node_dir.mkdir(parents=True, exist_ok=True)
    if isinstance(content, dict):
        content = yaml.dump(content)
    (node_dir / "node.yaml").write_text(content)


# ---------------------------------------------------------------------------
# TestExtendedNodeResolution (REQ-PLATFORM-007)
# ---------------------------------------------------------------------------


class TestExtendedNodeResolution:
    """TC-001/TC-002: extended/<name> references resolve from .artalized/extended/."""

    def test_extended_type_inherited_from_definition(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_extended_node_yaml(tmp_path, "lint", {"type": "script", "script": "ruff check ."})
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("lint_node", "extended/lint"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        node = config.nodes[0]
        assert node.type == NodeType.SCRIPT
        assert node.script == "ruff check ."

    def test_extended_model_inherited(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_extended_node_yaml(
            tmp_path, "review", {"type": "agent", "model": "sonnet", "contract": "local:review"}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("review_node", "extended/review"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert config.nodes[0].model == "sonnet"

    def test_extended_field_is_not_a_node_type(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_extended_node_yaml(tmp_path, "lint", {"type": "script", "script": "make lint"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("lint_node", "extended/lint"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert config.nodes[0].type == NodeType.SCRIPT


class TestExtendedNodeOverrides:
    """TC-003: extended prefabs support the same override mechanics as pack prefabs."""

    def test_instance_field_overrides_extended_definition(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_extended_node_yaml(tmp_path, "build", {"type": "script", "script": "make dev"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_prod", "extended/build", script="make prod"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        assert config.nodes[0].script == "make prod"

    def test_unspecified_fields_inherit_from_extended_definition(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_extended_node_yaml(
            tmp_path, "build", {"type": "script", "script": "make", "model": "haiku"}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "extended/build"),
        )

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        node = config.nodes[0]
        assert node.script == "make"
        assert node.model == "haiku"

    def test_two_instances_same_extended_node_independent_overrides(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_extended_node_yaml(tmp_path, "lint", {"type": "script", "script": "ruff check ."})
        pipeline_cfg = {
            "pipeline": {
                "id": "test",
                "nodes": {
                    "lint_ci": {"prefab": "extended/lint"},
                    "lint_strict": {
                        "prefab": "extended/lint",
                        "script": "ruff check . --select ALL",
                    },
                },
            }
        }
        pipeline_path = _write_pipeline(tmp_path, pipeline_cfg)

        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)

        node_map = {n.id: n for n in config.nodes}
        assert node_map["lint_ci"].script == "ruff check ."
        assert node_map["lint_strict"].script == "ruff check . --select ALL"


class TestExtendedNodeStartupValidation:
    """TC-005: engine startup fails fast for missing extended references."""

    def test_missing_extended_node_raises_startup_error(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "extended/nonexistent"),
        )

        with pytest.raises(PipelineStartupError, match="nonexistent"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_missing_extended_node_error_names_node_id(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("my_build_node", "extended/nonexistent"),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "nonexistent" in str(exc_info.value)

    def test_extended_prefix_without_name_rejected(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "extended/"),
        )

        with pytest.raises(PipelineStartupError):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_present_extended_node_passes_validation(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_extended_node_yaml(tmp_path, "lint", {"type": "script", "script": "ruff check ."})
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("lint_node", "extended/lint"),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.nodes[0].script == "ruff check ."

    def test_bare_prefab_reference_still_rejected(self, tmp_path: Path) -> None:
        """Unqualified references (no colon, no extended/ prefix) remain invalid."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_prefab_node("build_node", "nonexistent-bare"),
        )

        with pytest.raises(PipelineStartupError, match="qualified"):
            validate_pipeline_startup(tmp_path, pipeline_path)


# ---------------------------------------------------------------------------
# REQ-PIPELINE-010: Nested Pipeline Node
# ---------------------------------------------------------------------------


def _write_nested_pipeline(
    workspace: Path,
    name: str,
    nodes: dict,
    search_path: str = "pipelines",
    *,
    user_invocable: bool | None = None,
) -> Path:
    """Write a named pipeline YAML to the appropriate .artalized search path."""
    pipeline_dir = workspace / ".artalized" / search_path
    pipeline_dir.mkdir(parents=True, exist_ok=True)
    path = pipeline_dir / f"{name}.yaml"
    body: dict = {"id": name, "nodes": nodes}
    if user_invocable is not None:
        body["user_invocable"] = user_invocable
    path.write_text(yaml.dump({"pipeline": body}))
    return path


class TestPipelineNodeParsing:
    """TC-001: pipeline node type recognized in YAML (AC-1)."""

    def test_pipeline_node_type_parsed(self, tmp_path: Path) -> None:
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"sub": {"type": "pipeline", "pipeline": "my-sub"}}),
        )

        config = load_pipeline_config(pipeline_path)

        node = config.nodes[0]
        assert node.type == NodeType.PIPELINE
        assert node.pipeline_node_config is not None
        assert node.pipeline_node_config.name == "my-sub"

    def test_pipeline_node_inputs_map_parsed(self, tmp_path: Path) -> None:
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "my-sub",
                        "inputs": {"artifact": "demo-file", "mode": "fast"},
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        cfg = config.nodes[0].pipeline_node_config
        assert cfg is not None
        assert cfg.inputs == {"artifact": "demo-file", "mode": "fast"}

    def test_pipeline_node_without_inputs_is_valid(self, tmp_path: Path) -> None:
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"sub": {"type": "pipeline", "pipeline": "my-sub"}}),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.nodes[0].pipeline_node_config.inputs == {}

    def test_missing_pipeline_field_raises(self, tmp_path: Path) -> None:
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"sub": {"type": "pipeline"}}),
        )

        with pytest.raises(PipelineStartupError, match="'pipeline' field"):
            load_pipeline_config(pipeline_path)

    def test_non_string_inputs_map_raises(self, tmp_path: Path) -> None:
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"sub": {"type": "pipeline", "pipeline": "my-sub", "inputs": "not-a-map"}}
            ),
        )

        with pytest.raises(PipelineStartupError, match="mapping"):
            load_pipeline_config(pipeline_path)


class TestPipelineNodeSearchPaths:
    """TC-003: nested pipeline references resolve from configured search paths (AC-3)."""

    @pytest.fixture(autouse=True)
    def _isolated_platform_pack_source(self, tmp_path: Path, monkeypatch) -> None:
        """Point the platform pack layer at an empty fixture directory.

        A miss walks every pack via `list_pack_names` (REQ-EXTENSION-023), which
        includes the platform layer -- isolate it so these tests never depend on
        whatever `packs/` the running installation happens to resolve.
        """
        pack_source = tmp_path / "platform-packs"
        pack_source.mkdir(parents=True, exist_ok=True)
        monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(pack_source))

    def test_resolves_from_artalized_pipelines(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(tmp_path, "sub", {"step": {"type": "script", "script": "echo ok"}})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "sub"}}),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.nodes[0].pipeline_node_config.name == "sub"

    def test_resolves_from_extended_pipelines(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path,
            "custom-sub",
            {"step": {"type": "script", "script": "echo ok"}},
            search_path="extended/pipelines",
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "custom-sub"}}),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.nodes[0].pipeline_node_config.name == "custom-sub"

    def test_missing_nested_pipeline_raises_startup_error(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "ghost-pipeline"}}),
        )

        with pytest.raises(PipelineStartupError, match="ghost-pipeline"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_missing_nested_pipeline_error_names_both_search_paths(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "missing"}}),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        msg = str(exc_info.value)
        assert "pipelines/" in msg
        assert "extended/pipelines/" in msg


class TestPipelineNodeCycleDetection:
    """TC-004: cycle detection prevents infinite recursion (AC-4)."""

    def test_direct_self_reference_raises(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        self_ref_path = tmp_path / ".artalized" / "pipelines" / "self-ref.yaml"
        self_ref_path.parent.mkdir(parents=True, exist_ok=True)
        self_ref_path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "self-ref",
                        "nodes": {"loop": {"type": "pipeline", "pipeline": "self-ref"}},
                    }
                }
            )
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "self-ref"}}),
        )

        with pytest.raises(PipelineStartupError, match="cycle"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_indirect_cycle_raises(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipelines_dir = tmp_path / ".artalized" / "pipelines"
        pipelines_dir.mkdir(parents=True, exist_ok=True)
        (pipelines_dir / "cycle-a.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "cycle-a",
                        "nodes": {"step": {"type": "pipeline", "pipeline": "cycle-b"}},
                    }
                }
            )
        )
        (pipelines_dir / "cycle-b.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "cycle-b",
                        "nodes": {"step": {"type": "pipeline", "pipeline": "cycle-a"}},
                    }
                }
            )
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "cycle-a"}}),
        )

        with pytest.raises(PipelineStartupError, match="cycle"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_valid_nested_chain_no_false_positive(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        pipelines_dir = tmp_path / ".artalized" / "pipelines"
        pipelines_dir.mkdir(parents=True, exist_ok=True)
        (pipelines_dir / "chain-c.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "chain-c",
                        "nodes": {"step": {"type": "script", "script": "echo c"}},
                    }
                }
            )
        )
        (pipelines_dir / "chain-b.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "chain-b",
                        "nodes": {"step": {"type": "pipeline", "pipeline": "chain-c"}},
                    }
                }
            )
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"run": {"type": "pipeline", "pipeline": "chain-b"}}),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert any(n.type == NodeType.PIPELINE for n in config.nodes)


class TestPipelineNodeExecution:
    """TC-002 / TC-005 / TC-006: execution, output access, observation interface (AC-2, 5, 6)."""

    def test_nested_pipeline_executes_as_contained_unit(self, tmp_path: Path) -> None:
        """AC-2: nested pipeline runs and parent resumes after it completes."""
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path, "inner", {"step": {"type": "script", "script": "echo inner"}}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "before": {
                        "type": "script",
                        "script": "echo before",
                        "outputs": {"output": "stdout"},
                    },
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "inner",
                        "input": {"upstream_output": "${nodes.before.output}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"upstream_output": "${nodes.sub.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-nested")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed.append(f"{pipeline_id}:{node.id}")
            if node.output_schema:
                return json.dumps({"output": f"output-of-{node.id}"}), None
            return f"output-of-{node.id}", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            result = run_pipeline("pipe-nested", pipeline_path, tmp_path, store)

        assert "pipe-nested:before" in executed
        assert "pipe-nested:after" in executed
        assert any(e.startswith("pipe-nested/sub:") for e in executed)
        assert store.get_pipeline("pipe-nested")["status"] == "complete"
        assert result is not None

    def test_inputs_seeded_into_nested_pipeline_entry_nodes(self, tmp_path: Path) -> None:
        """AC-1 / AC-2: inputs declared via 'inputs:' override pipeline variables in the
        nested pipeline; the consumer entry node runs with the overridden value."""
        _write_model_mapping(tmp_path)
        # The nested pipeline declares 'artifact' as a variable; the consumer
        # node references it via the map form so the engine can resolve it.
        nested_dir = tmp_path / ".artalized" / "pipelines"
        nested_dir.mkdir(parents=True, exist_ok=True)
        (nested_dir / "takes-input.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "takes-input",
                        "variables": {"artifact": "default-value"},
                        "nodes": {
                            "consumer": {
                                "type": "script",
                                "script": "echo ok",
                                "input": {"artifact": "${pipeline.artifact}"},
                            }
                        },
                    }
                }
            )
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "takes-input",
                        "inputs": {"artifact": "my-value"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-inputs")
        executed_nodes: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            executed_nodes.append(node.id)
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-inputs", pipeline_path, tmp_path, store)

        assert "consumer" in executed_nodes

    def test_nested_pipeline_inputs_resolve_expressions(self, tmp_path: Path) -> None:
        """REQ-PIPELINE-028 AC-002: ${...} expressions inside a `type: pipeline`
        node's `inputs:` block are resolved against the parent's variable store
        before forwarding to the nested run_pipeline."""
        _write_model_mapping(tmp_path)
        nested_dir = tmp_path / ".artalized" / "pipelines"
        nested_dir.mkdir(parents=True, exist_ok=True)
        (nested_dir / "consumes-region.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "consumes-region",
                        "variables": {"artifact": "default-value"},
                        "nodes": {
                            "consumer": {
                                "type": "script",
                                "script": "echo ok",
                                "input": {"artifact": "${pipeline.artifact}"},
                            }
                        },
                    }
                }
            )
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "consumes-region",
                        "inputs": {"artifact": "${pipeline.region}"},
                    },
                },
                variables={"region": "us-east"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-nested-expr")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline("pipe-nested-expr", pipeline_path, tmp_path, store)

        nested_variables = _query_run_variables(tmp_path / "state.db", "pipe-nested-expr/sub")
        assert nested_variables.get("nodes.consumer.input.artifact") == "us-east"

    def test_downstream_node_references_pipeline_node_output(self, tmp_path: Path) -> None:
        """AC-5: downstream parent nodes can reference <pipeline_node>.output."""
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path, "produces", {"step": {"type": "script", "script": "echo val"}}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "sub": {"type": "pipeline", "pipeline": "produces"},
                    "consumer": {
                        "type": "script",
                        "script": "echo consume",
                        "input": {"upstream_output": "${nodes.sub.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        node_map = {n.id: n for n in config.nodes}
        assert node_map["consumer"].input_map == {"upstream_output": "${nodes.sub.output}"}

    def test_nested_pipeline_registered_in_state_store_with_parent_tracking(
        self, tmp_path: Path
    ) -> None:
        """AC-6: state store records nested pipeline with parent_pipeline_id / parent_node_id."""
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path, "tracked", {"step": {"type": "script", "script": "echo ok"}}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"sub": {"type": "pipeline", "pipeline": "tracked"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-parent")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline("pipe-parent", pipeline_path, tmp_path, store)

        nested_record = store.get_pipeline("pipe-parent/sub")
        assert nested_record is not None
        assert nested_record["parent_pipeline_id"] == "pipe-parent"
        assert nested_record["parent_node_id"] == "sub"
        assert nested_record["status"] == "complete"

    # REQ-PIPELINE-016 AC-003: subpipeline invocation is unaffected by the flag.
    def test_subpipeline_with_user_invocable_false_runs_to_completion(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path,
            "hidden-child",
            {"step": {"type": "script", "script": "echo child"}},
            user_invocable=False,
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"sub": {"type": "pipeline", "pipeline": "hidden-child"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-flag-regression")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline("pipe-flag-regression", pipeline_path, tmp_path, store)

        nested_record = store.get_pipeline("pipe-flag-regression/sub")
        assert nested_record is not None
        assert nested_record["status"] == "complete"

    def test_nested_pipeline_retry_does_not_raise_unique_constraint(self, tmp_path: Path) -> None:
        """Invoking run_pipeline twice for the same parent pipeline (simulating a
        server retry) must not raise a UNIQUE constraint error on engine_pipelines.
        The second call re-uses the existing engine_pipelines row for the nested
        pipeline and completes normally."""
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path, "inner", {"step": {"type": "script", "script": "echo inner"}}
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "sub": {"type": "pipeline", "pipeline": "inner"},
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-retry")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline("pipe-retry", pipeline_path, tmp_path, store)
            run_pipeline("pipe-retry", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-retry")["status"] == "complete"
        assert store.get_pipeline("pipe-retry/sub")["status"] == "complete"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-012: Fan-out and Merge node types
# ---------------------------------------------------------------------------


class TestFanOutParsing:
    def test_fan_out_node_parses_with_inline_items(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["us-east", "eu-west", "ap-south"],
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.type == NodeType.FAN_OUT
        assert node.fan_out_config is not None
        assert node.fan_out_config.items == ["us-east", "eu-west", "ap-south"]

    def test_fan_out_coerces_non_string_scalar_items(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"counts": {"type": "fan-out", "items": [1, 2, 3]}}),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "counts")
        assert node.fan_out_config is not None
        assert node.fan_out_config.items == ["1", "2", "3"]

    def test_fan_out_without_items_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"x": {"type": "fan-out"}}),
        )
        with pytest.raises(PipelineStartupError, match="items"):
            load_pipeline_config(pipeline_path)

    def test_fan_out_empty_items_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"x": {"type": "fan-out", "items": []}}),
        )
        with pytest.raises(PipelineStartupError, match="must not be empty"):
            load_pipeline_config(pipeline_path)

    def test_fan_out_dict_item_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"x": {"type": "fan-out", "items": [{"a": 1}]}}),
        )
        with pytest.raises(PipelineStartupError, match="must be a scalar"):
            load_pipeline_config(pipeline_path)


class TestMergeParsing:
    def test_merge_node_parses(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b"],
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "sync")
        assert node.type == NodeType.MERGE
        assert node.input_map == {"upstream_output": "${nodes.regions.output}"}
        assert node.merge_inputs is None

    def test_converge_merge_parses_inputs_list(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "choose",
                    },
                    "branch_b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.gate.conflicts}"},
                        "outputs": {"output": "stdout"},
                    },
                    "sync": {
                        "type": "merge",
                        "converge": ["gate.clean", "branch_b.output"],
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "sync")
        assert node.type == NodeType.MERGE
        assert node.merge_inputs is not None
        assert len(node.merge_inputs) == 2
        assert node.merge_inputs[0].upstream_node == "gate"
        assert node.merge_inputs[0].output_channel == "clean"
        assert node.merge_inputs[1].upstream_node == "branch_b"
        assert node.merge_inputs[1].output_channel == "output"


class TestFanOutMergeValidation:
    def test_arity_cap_rejects_oversized_fan_out(self, tmp_path, monkeypatch):
        _write_model_mapping(tmp_path)
        monkeypatch.setenv("ARTALIZED_MAX_FAN_OUT_ARITY", "2")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b", "c"],
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "exceeds max fan-out arity 2" in str(exc.value)

    def test_arity_cap_accepts_at_limit(self, tmp_path, monkeypatch):
        _write_model_mapping(tmp_path)
        monkeypatch.setenv("ARTALIZED_MAX_FAN_OUT_ARITY", "3")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b", "c"],
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert len(node.fan_out_config.items) == 3

    def test_merge_without_input_rejected(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"sync": {"type": "merge"}}),
        )
        with pytest.raises(PipelineStartupError, match="merge"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_merge_with_non_fanout_upstream_rejected(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "sync": {"type": "merge", "input": {"upstream_output": "${nodes.a.output}"}},
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "must be downstream of a 'fan-out'" in str(exc.value)

    def test_converge_merge_without_logic_upstream_rejected(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.a.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "sync": {
                        "type": "merge",
                        "converge": ["a.output", "b.output"],
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "agent_router" in str(exc.value) or "outputs" in str(exc.value)

    def test_converge_merge_with_one_entry_rejected(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "additional_context": "choose",
                    },
                    "sync": {
                        "type": "merge",
                        "converge": ["gate.clean"],
                    },
                }
            ),
        )
        with pytest.raises((PipelineStartupError, ValueError)):
            load_pipeline_config(pipeline_path)


# ---------------------------------------------------------------------------
# REQ-PIPELINE-017: Dynamic Fan-Out -- schema and validation
# ---------------------------------------------------------------------------


class TestDynamicFanOutParsing:
    def test_dynamic_fan_out_parses_without_items(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config is not None
        assert node.fan_out_config.dynamic is True
        assert node.fan_out_config.items == []
        assert node.fan_out_config.policy == "fail_fast"

    def test_dynamic_fan_out_with_items_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                        "items": ["a", "b"],
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="dynamic: true"):
            load_pipeline_config(pipeline_path)

    def test_dynamic_non_bool_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": "yes",
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="'dynamic' must be a boolean"):
            load_pipeline_config(pipeline_path)

    def test_policy_default_and_explicit_fail_fast(self, tmp_path):
        # Static fan-out with explicit fail_fast
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b"],
                        "policy": "fail_fast",
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config.policy == "fail_fast"

        # Dynamic fan-out with explicit fail_fast
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                        "policy": "fail_fast",
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config.policy == "fail_fast"

        # Static fan-out with no policy declared defaults to fail_fast
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"regions": {"type": "fan-out", "items": ["a", "b"]}}),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config.policy == "fail_fast"

    def test_policy_partial_success_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b"],
                        "policy": "partial_success",
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert (
            next(n for n in config.nodes if n.id == "regions").fan_out_config.policy
            == "partial_success"
        )

        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                        "policy": "partial_success",
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert (
            next(n for n in config.nodes if n.id == "regions").fan_out_config.policy
            == "partial_success"
        )

    def test_policy_invalid_value_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a"],
                        "policy": "panic",
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc:
            load_pipeline_config(pipeline_path)
        assert "'policy' must be one of" in str(exc.value)
        assert "panic" in str(exc.value)


class TestFanOutStubArityParsing:
    """REQ-PIPELINE-071 AC-003: optional declared branch count for path enumeration."""

    def test_dynamic_fan_out_with_stub_arity_parses(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                        "stub_arity": 3,
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config.stub_arity == 3

    def test_dynamic_fan_out_without_stub_arity_defaults_to_none(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config.stub_arity is None

    def test_stub_arity_non_int_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                        "stub_arity": "three",
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="stub_arity"):
            load_pipeline_config(pipeline_path)

    def test_stub_arity_zero_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                        "stub_arity": 0,
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="stub_arity"):
            load_pipeline_config(pipeline_path)

    def test_stub_arity_on_static_fan_out_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b"],
                        "stub_arity": 2,
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="stub_arity"):
            load_pipeline_config(pipeline_path)


class TestDynamicFanOutValidation:
    def test_dynamic_fan_out_requires_input_reference(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"regions": {"type": "fan-out", "dynamic": True}}),
        )
        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "requires an 'input'" in str(exc.value)

    def test_dynamic_fan_out_skips_startup_arity_check(self, tmp_path, monkeypatch):
        _write_model_mapping(tmp_path)
        monkeypatch.setenv("ARTALIZED_MAX_FAN_OUT_ARITY", "2")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config.dynamic is True

    def test_static_arity_cap_still_enforced(self, tmp_path, monkeypatch):
        # Regression check: dynamic-aware arity skip must not relax the
        # static-mode cap.
        _write_model_mapping(tmp_path)
        monkeypatch.setenv("ARTALIZED_MAX_FAN_OUT_ARITY", "2")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b", "c"],
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="exceeds max fan-out arity 2"):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestFanOutMergeExecution:
    def test_fan_out_persists_n_distinct_instance_rows(self, tmp_path):
        """TC-001 / TC-002 / TC-005."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["us-east", "eu-west", "ap-south"],
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-fan")

        run_pipeline("pipe-fan", pipeline_path, tmp_path, store)

        rows = store.get_instance_rows("pipe-fan", "regions")
        assert len(rows) == 3
        assert [row["instance_index"] for row in rows] == [0, 1, 2]
        assert [row["output"] for row in rows] == ["us-east", "eu-west", "ap-south"]
        assert all(row["status"] == "complete" for row in rows)

    def test_merge_gates_until_all_fan_out_instances_complete(self, tmp_path):
        """TC-003: merge is a synchronization barrier with empty output."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b", "c"],
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                    "finalize": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"upstream_output": "${nodes.sync.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-merge")
        executed: list[str] = []

        def fake_execute(node, *args, **kwargs):
            executed.append(node.id)
            return "done", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-merge", pipeline_path, tmp_path, store)

        # All 3 fan-out instances completed before merge
        fanout_rows = store.get_instance_rows("pipe-merge", "regions")
        merge_rows = store.get_instance_rows("pipe-merge", "sync")
        assert len(fanout_rows) == 3
        assert len(merge_rows) == 1
        assert merge_rows[0]["status"] == "complete"
        assert merge_rows[0]["output"] == ""
        # Every fan-out completed_at <= merge completed_at
        for row in fanout_rows:
            assert row["completed_at"] <= merge_rows[0]["completed_at"]
        # Downstream script ran exactly once after the merge
        assert executed == ["finalize"]
        finalize_rows = store.get_instance_rows("pipe-merge", "finalize")
        assert len(finalize_rows) == 1
        assert finalize_rows[0]["status"] == "complete"

    def test_fan_out_without_merge_runs_fire_and_forget(self, tmp_path):
        """TC-004: fan-out without downstream merge is valid and completes."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b", "c"],
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-fire")

        run_pipeline("pipe-fire", pipeline_path, tmp_path, store)

        record = store.get_pipeline("pipe-fire")
        assert record["status"] == "complete"
        rows = store.get_instance_rows("pipe-fire", "regions")
        assert len(rows) == 3
        assert all(row["status"] == "complete" for row in rows)

    def test_fan_out_with_five_items_unique_constraint_holds(self, tmp_path):
        """TC-005: per-instance UNIQUE constraint enforced via the engine path."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b", "c", "d", "e"],
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-five")

        run_pipeline("pipe-five", pipeline_path, tmp_path, store)

        rows = store.get_instance_rows("pipe-five", "regions")
        assert [row["instance_index"] for row in rows] == [0, 1, 2, 3, 4]


# ---------------------------------------------------------------------------
# REQ-BUG-035: fan-out `concurrency: sequential`
# ---------------------------------------------------------------------------


def _sequential_region_nodes(
    concurrency: str | None,
    *,
    policy: str = "fail_fast",
    dynamic: bool = False,
    items: tuple[str, ...] = ("a", "b", "c"),
) -> dict:
    """A start -> fan-out -> work -> merge region whose branches write markers."""
    fan_out: dict = {
        "type": "fan-out",
        "policy": policy,
        "outputs": {"results": "${nodes.work.result}[]"},
        "input": {"u": "${nodes.begin.output}"},
    }
    if dynamic:
        fan_out["dynamic"] = True
        fan_out["input"] = {"u": "${nodes.producer.output}"}
    else:
        fan_out["items"] = list(items)
    nodes: dict = {"begin": {"type": "start", "run_lane": "main"}}
    if dynamic:
        nodes["producer"] = {"type": "script", "script": "echo placeholder"}
    if concurrency is not None:
        fan_out["concurrency"] = concurrency
    nodes["regions"] = fan_out
    nodes["work"] = {
        "type": "script",
        "script": "echo",
        "outputs": {"result": {"type": "string"}},
        "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
    }
    nodes["sync"] = {"type": "merge", "input": {"u": "${nodes.work.result}"}}
    return nodes


def _marker_executor(marker: Path, fail_on: str | None = None, items: str = "a\nb\nc"):
    """A fake ``execute_node`` whose ``work`` branches append start/end markers."""
    import time

    def fake_execute(node, *args, **kwargs):
        if node.id == "producer":
            return items, None
        if node.id != "work":
            return "done", None
        item = json.loads(kwargs["upstream_input"])["item"]
        with marker.open("a") as handle:
            handle.write(f"start:{item}\n")
        time.sleep(0.02)
        if item == fail_on:
            raise NodeExecutionError(f"branch {item} failed")
        with marker.open("a") as handle:
            handle.write(f"end:{item}\n")
        return json.dumps({"result": f"out-{item}"}), None

    return fake_execute


def _run_sequential(tmp_path, nodes, pipeline_id, fake_execute, *, expect_failure=False):
    _write_model_mapping(tmp_path)
    pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(nodes))
    store = _make_store(tmp_path)
    _register(store, pipeline_id)
    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        if expect_failure:
            with pytest.raises(Exception):
                run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
        else:
            run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
    return store


class TestSequentialFanOutParsing:
    def test_concurrency_defaults_to_parallel(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"regions": {"type": "fan-out", "items": ["a"]}}),
        )
        config = load_pipeline_config(pipeline_path)
        assert config.nodes[0].fan_out_config.concurrency == "parallel"

    @pytest.mark.parametrize("value", ["parallel", "sequential"])
    def test_declared_concurrency_is_parsed(self, tmp_path, value):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"regions": {"type": "fan-out", "items": ["a"], "concurrency": value}}
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert config.nodes[0].fan_out_config.concurrency == value

    def test_dynamic_fan_out_accepts_sequential(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo x"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "concurrency": "sequential",
                        "input": {"u": "${nodes.producer.output}"},
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "regions")
        assert node.fan_out_config.concurrency == "sequential"

    @pytest.mark.parametrize("value", ["serial", "", 3, True, ["sequential"]])
    def test_unknown_or_non_string_concurrency_refused_naming_the_node(self, tmp_path, value):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"regions": {"type": "fan-out", "items": ["a"], "concurrency": value}}
            ),
        )
        with pytest.raises(
            PipelineStartupError, match="regions.*concurrency.*parallel.*sequential"
        ):
            load_pipeline_config(pipeline_path)

    def test_concurrency_on_a_non_fan_out_node_refused(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo x", "concurrency": "sequential"}}
            ),
        )
        with pytest.raises(PipelineStartupError, match="step.*concurrency.*fan-out"):
            load_pipeline_config(pipeline_path)


class TestSequentialFanOut:
    def test_static_branches_run_in_item_order_and_never_overlap(self, tmp_path):
        marker = tmp_path / "marker.txt"
        store = _run_sequential(
            tmp_path,
            _sequential_region_nodes("sequential"),
            "pipe-seq",
            _marker_executor(marker),
        )

        assert marker.read_text().splitlines() == [
            "start:a",
            "end:a",
            "start:b",
            "end:b",
            "start:c",
            "end:c",
        ]
        rows = store.get_instance_rows("pipe-seq", "regions")
        assert [row["status"] for row in rows] == ["complete"] * 3
        assert [row["output"] for row in rows] == ["a", "b", "c"]
        for earlier, later in zip(rows, rows[1:]):
            assert earlier["completed_at"] <= later["started_at"]
        values = json.loads(store.get_variable("pipe-seq", "nodes.regions.output", "results"))
        assert values == ["out-a", "out-b", "out-c"]

    def test_dynamic_branches_run_in_item_order_and_never_overlap(self, tmp_path):
        marker = tmp_path / "marker.txt"
        store = _run_sequential(
            tmp_path,
            _sequential_region_nodes("sequential", dynamic=True),
            "pipe-seq-dyn",
            _marker_executor(marker),
        )

        lines = marker.read_text().splitlines()
        assert lines == ["start:a", "end:a", "start:b", "end:b", "start:c", "end:c"]
        rows = store.get_instance_rows("pipe-seq-dyn", "regions")
        assert [row["status"] for row in rows] == ["complete"] * 3
        values = json.loads(store.get_variable("pipe-seq-dyn", "nodes.regions.output", "results"))
        assert values == ["out-a", "out-b", "out-c"]

    def test_fail_fast_leaves_later_branches_not_started(self, tmp_path):
        marker = tmp_path / "marker.txt"
        store = _run_sequential(
            tmp_path,
            _sequential_region_nodes("sequential"),
            "pipe-seq-ff",
            _marker_executor(marker, fail_on="b"),
            expect_failure=True,
        )

        assert "start:c" not in marker.read_text()
        rows = store.get_instance_rows("pipe-seq-ff", "regions")
        assert [row["status"] for row in rows] == ["complete", "failed", "not_started"]
        assert "branch b failed" in rows[1]["error"]
        assert store.get_pipeline("pipe-seq-ff")["status"] == "failed"

    def test_partial_success_still_starts_the_next_branch(self, tmp_path):
        marker = tmp_path / "marker.txt"
        store = _run_sequential(
            tmp_path,
            _sequential_region_nodes("sequential", policy="partial_success"),
            "pipe-seq-ps",
            _marker_executor(marker, fail_on="b"),
        )

        assert "start:c" in marker.read_text()
        rows = store.get_instance_rows("pipe-seq-ps", "regions")
        assert [row["status"] for row in rows] == ["complete", "failed", "complete"]
        values = json.loads(store.get_variable("pipe-seq-ps", "nodes.regions.output", "results"))
        errors = json.loads(
            store.get_variable("pipe-seq-ps", "nodes.regions.output", "results_errors")
        )
        assert values == ["out-a", None, "out-c"]
        assert errors[0] is None and errors[1] is not None and errors[2] is None
        assert store.get_pipeline("pipe-seq-ps")["status"] == "complete"
        merge_rows = store.get_instance_rows("pipe-seq-ps", "sync")
        assert [row["status"] for row in merge_rows] == ["complete"]

    @pytest.mark.parametrize("concurrency", [None, "parallel"])
    def test_without_the_field_every_branch_runs_and_aggregates_in_item_order(
        self, tmp_path, concurrency
    ):
        marker = tmp_path / "marker.txt"
        store = _run_sequential(
            tmp_path,
            _sequential_region_nodes(concurrency),
            "pipe-par",
            _marker_executor(marker),
        )

        starts = [line for line in marker.read_text().splitlines() if line.startswith("start:")]
        assert sorted(starts) == ["start:a", "start:b", "start:c"]
        rows = store.get_instance_rows("pipe-par", "regions")
        assert [row["status"] for row in rows] == ["complete"] * 3
        values = json.loads(store.get_variable("pipe-par", "nodes.regions.output", "results"))
        assert values == ["out-a", "out-b", "out-c"]

    def test_reference_pipeline_runs_in_item_order(self, tmp_path):
        """The reference-pack pipeline isolating `concurrency: sequential` (demo surface)."""
        document = yaml.safe_load(
            (_EXAMPLE_PIPELINES / "example-fan-out-sequential.yaml").read_text()
        )
        document["pipeline"].pop("pack")
        assert document["pipeline"]["nodes"]["steps"]["concurrency"] == "sequential"
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, document)
        store = _make_store(tmp_path)
        _register(store, "example-fan-out-sequential")
        started: list[str] = []

        def fake_execute(node, *args, **kwargs):
            if node.id == "step":
                branch = json.loads(kwargs["upstream_input"])["branch"]
                started.append(branch)
                return json.dumps({"output": f"done:{branch}"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("example-fan-out-sequential", pipeline_path, tmp_path, store)

        assert started == ["first", "second", "third"]
        assert store.get_pipeline("example-fan-out-sequential")["status"] == "complete"
        steps_key = document["pipeline"]["nodes"]["steps"]["uuid"]
        rows = store.get_instance_rows("example-fan-out-sequential", steps_key)
        assert [row["status"] for row in rows] == ["complete"] * 3
        done = json.loads(
            store.get_variable("example-fan-out-sequential", f"nodes.{steps_key}.output", "done")
        )
        assert [json.loads(entry)["output"] for entry in done] == [
            "done:first",
            "done:second",
            "done:third",
        ]

    def test_cancel_stops_the_branch_in_progress_and_starts_no_other(self, tmp_path):
        """A real SIGTERM, the signal the server cancels an engine with."""
        import os
        import signal
        import subprocess
        import sys
        import time

        _write_model_mapping(tmp_path)
        _write_pipeline(tmp_path, _minimal_pipeline(_sequential_region_nodes("sequential")))
        store = _make_store(tmp_path)
        _register(store, "pipe-seq-cancel")
        marker = tmp_path / "marker.txt"
        sentinel = tmp_path / "never-created"
        driver = tmp_path / "driver" / "drive.py"
        driver.parent.mkdir()
        driver.write_text(
            "import sys, time, json\n"
            "from pathlib import Path\n"
            "from unittest.mock import patch\n"
            "from artalized_pipeline.engine import run_pipeline\n"
            "from artalized_pipeline.state import SQLiteStateStore\n"
            "root, marker, sentinel = (Path(arg) for arg in sys.argv[1:4])\n"
            "def fake(node, *args, **kwargs):\n"
            "    if node.id != 'work':\n"
            "        return 'done', None\n"
            "    item = json.loads(kwargs['upstream_input'])['item']\n"
            "    with marker.open('a') as handle:\n"
            "        handle.write('start:' + item + '\\n')\n"
            "    while not sentinel.exists():\n"
            "        time.sleep(0.05)\n"
            "    return json.dumps({'result': item}), None\n"
            "store = SQLiteStateStore(root / 'state.db')\n"
            "with patch('artalized_pipeline.engine.execute_node', side_effect=fake):\n"
            "    run_pipeline('pipe-seq-cancel', root / 'pipeline.yaml', root, store)\n"
        )
        process = subprocess.Popen(
            [sys.executable, "-I", str(driver), str(tmp_path), str(marker), str(sentinel)],
            env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
        )
        try:
            deadline = time.monotonic() + 30
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.05)
            assert marker.exists(), "the first branch never started"
            process.send_signal(signal.SIGTERM)
            process.wait(timeout=30)
        finally:
            if process.poll() is None:
                process.kill()

        assert marker.read_text().splitlines() == ["start:a"]
        rows = store.get_instance_rows("pipe-seq-cancel", "regions")
        assert [row["status"] for row in rows] == ["running", "pending", "pending"]


# ---------------------------------------------------------------------------
# REQ-PIPELINE-017: Dynamic Fan-Out -- runtime execution
# ---------------------------------------------------------------------------


def _dynamic_pipeline_with_producer(producer_output: str) -> dict:
    """Build a minimal `producer -> regions (dynamic fan-out)` pipeline.

    The producer is a `script` node whose execution is patched in tests so
    the engine never invokes a subprocess.
    """
    return _minimal_pipeline(
        {
            "producer": {"type": "script", "script": "echo placeholder"},
            "regions": {
                "type": "fan-out",
                "dynamic": True,
                "input": {"upstream_output": "${nodes.producer.output}"},
            },
        }
    )


class TestConvergeMergeExecution:
    """Converge-form merge fires on the first branch that arrives (any-complete)."""

    def _converge_pipeline(self) -> dict:
        """Build: start -> logic -> [clean_step | conflicts_step] -> converge -> downstream."""
        return _minimal_pipeline(
            {
                "check": {
                    "type": "agent_router",
                    "contract": "my-skill",
                    "additional_context": "route",
                },
                "clean_step": {
                    "type": "script",
                    "script": "echo clean",
                    "input": {"upstream_output": "${nodes.check.clean}"},
                    "outputs": {"output": "stdout"},
                },
                "conflicts_step": {
                    "type": "script",
                    "script": "echo conflicts",
                    "input": {"upstream_output": "${nodes.check.conflicts}"},
                    "outputs": {"output": "stdout"},
                },
                "converge": {
                    "type": "merge",
                    "converge": ["clean_step.output", "conflicts_step.output"],
                },
                "downstream": {
                    "type": "script",
                    "script": "echo done",
                    "input": {"upstream_output": "${nodes.converge.output}"},
                },
            }
        )

    def test_clean_branch_fires_merge_immediately(self, tmp_path):
        """TC-EX-001: logic routes to clean; clean_step runs; converge fires; downstream runs."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, self._converge_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-conv-clean")
        executed: list[str] = []

        def fake_execute(node, *args, **kwargs):
            executed.append(node.id)
            if node.id == "check":
                return "clean", None
            if node.output_schema:
                return json.dumps({"output": f"output-{node.id}"}), None
            return f"output-{node.id}", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-conv-clean", pipeline_path, tmp_path, store)

        assert executed == ["check", "clean_step", "downstream"]
        converge_rows = store.get_instance_rows("pipe-conv-clean", "converge")
        assert len(converge_rows) == 1
        assert converge_rows[0]["status"] == "complete"
        # clean_step now declares a typed 'output' key (REQ-PIPELINE-034
        # AC-010 requires an explicit outputs: schema to be referenceable via
        # converge), so its captured -- and passed-through -- value is JSON.
        assert converge_rows[0]["output"] == json.dumps({"output": "output-clean_step"})
        downstream_rows = store.get_instance_rows("pipe-conv-clean", "downstream")
        assert len(downstream_rows) == 1
        assert downstream_rows[0]["status"] == "complete"

    def test_conflicts_branch_fires_merge_after_conflicts_step(self, tmp_path):
        """TC-EX-002: logic routes to conflicts; conflicts_step runs; converge fires; downstream runs."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, self._converge_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-conv-conflicts")
        executed: list[str] = []

        def fake_execute(node, *args, **kwargs):
            executed.append(node.id)
            if node.id == "check":
                return "conflicts", None
            if node.output_schema:
                return json.dumps({"output": f"output-{node.id}"}), None
            return f"output-{node.id}", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-conv-conflicts", pipeline_path, tmp_path, store)

        assert executed == ["check", "conflicts_step", "downstream"]
        converge_rows = store.get_instance_rows("pipe-conv-conflicts", "converge")
        assert len(converge_rows) == 1
        assert converge_rows[0]["status"] == "complete"
        # conflicts_step now declares a typed 'output' key (REQ-PIPELINE-034
        # AC-010), so its captured -- and passed-through -- value is JSON.
        assert converge_rows[0]["output"] == json.dumps({"output": "output-conflicts_step"})
        downstream_rows = store.get_instance_rows("pipe-conv-conflicts", "downstream")
        assert len(downstream_rows) == 1
        assert downstream_rows[0]["status"] == "complete"


# ---------------------------------------------------------------------------


class TestDynamicFanOutExecution:
    def test_spawns_one_branch_per_non_empty_line(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _dynamic_pipeline_with_producer("alpha\nbeta\n\ngamma\n"),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dyn-spawn")

        def fake_execute(node, *args, **kwargs):
            assert node.id == "producer"
            return "alpha\nbeta\n\ngamma\n", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-dyn-spawn", pipeline_path, tmp_path, store)

        rows = store.get_instance_rows("pipe-dyn-spawn", "regions")
        assert len(rows) == 3
        assert [row["instance_index"] for row in rows] == [0, 1, 2]
        assert [row["output"] for row in rows] == ["alpha", "beta", "gamma"]
        assert all(row["status"] == "complete" for row in rows)

    def test_empty_upstream_output_runs_zero_branches(self, tmp_path):
        """REQ-PIPELINE-126 AC-001: an empty list is zero branches, not a failure."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _dynamic_pipeline_with_producer(""),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dyn-empty")

        with patch(
            "artalized_pipeline.engine.execute_node", side_effect=lambda *a, **k: ("", None)
        ):
            run_pipeline("pipe-dyn-empty", pipeline_path, tmp_path, store)
        record = store.get_pipeline("pipe-dyn-empty")
        assert record["status"] != "failed"
        assert store.get_instance_rows("pipe-dyn-empty", "regions") == []

    def test_whitespace_only_upstream_output_runs_zero_branches(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _dynamic_pipeline_with_producer("   \n\n\t\n"),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dyn-ws")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: ("   \n\n\t\n", None),
        ):
            run_pipeline("pipe-dyn-ws", pipeline_path, tmp_path, store)
        assert store.get_pipeline("pipe-dyn-ws")["status"] != "failed"
        assert store.get_instance_rows("pipe-dyn-ws", "regions") == []

    def test_runtime_arity_cap_enforced(self, tmp_path, monkeypatch):
        _write_model_mapping(tmp_path)
        monkeypatch.setenv("ARTALIZED_MAX_FAN_OUT_ARITY", "2")
        pipeline_path = _write_pipeline(
            tmp_path,
            _dynamic_pipeline_with_producer("a\nb\nc"),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dyn-cap")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: ("a\nb\nc", None),
        ):
            with pytest.raises(NodeExecutionError) as exc:
                run_pipeline("pipe-dyn-cap", pipeline_path, tmp_path, store)
        assert "arity 3" in str(exc.value)
        assert "ARTALIZED_MAX_FAN_OUT_ARITY" in str(exc.value)
        # No branch rows materialised; only the failure marker for the fan-out.
        rows = store.get_instance_rows("pipe-dyn-cap", "regions")
        assert [row["status"] for row in rows] == ["failed"]

    def test_merge_waits_for_dynamic_branches(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo placeholder"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                    "finalize": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"upstream_output": "${nodes.sync.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dyn-merge")
        executed: list[str] = []

        def fake_execute(node, *args, **kwargs):
            executed.append(node.id)
            if node.id == "producer":
                return "a\nb\nc", None
            return "done", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-dyn-merge", pipeline_path, tmp_path, store)

        fanout_rows = store.get_instance_rows("pipe-dyn-merge", "regions")
        merge_rows = store.get_instance_rows("pipe-dyn-merge", "sync")
        finalize_rows = store.get_instance_rows("pipe-dyn-merge", "finalize")
        assert len(fanout_rows) == 3
        assert all(row["status"] == "complete" for row in fanout_rows)
        assert len(merge_rows) == 1 and merge_rows[0]["status"] == "complete"
        # merge completed_at >= every fan-out completed_at
        for row in fanout_rows:
            assert row["completed_at"] <= merge_rows[0]["completed_at"]
        # producer ran once, finalize ran once -- no per-branch fan-out execution
        assert executed == ["producer", "finalize"]
        assert len(finalize_rows) == 1
        assert finalize_rows[0]["status"] == "complete"

    def test_branch_rows_appear_only_after_runtime_spawn(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _dynamic_pipeline_with_producer("alpha\nbeta\ngamma\ndelta"),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dyn-runtime")
        assert store.count_instances("pipe-dyn-runtime", "regions") == 0

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: ("alpha\nbeta\ngamma\ndelta", None),
        ):
            run_pipeline("pipe-dyn-runtime", pipeline_path, tmp_path, store)

        assert store.count_instances("pipe-dyn-runtime", "regions") == 4
        assert store.count_terminal_instances("pipe-dyn-runtime", "regions") == 4
        rows = store.get_instance_rows("pipe-dyn-runtime", "regions")
        assert [row["output"] for row in rows] == [
            "alpha",
            "beta",
            "gamma",
            "delta",
        ]

    def test_partial_success_policy_does_not_block_merge(self, tmp_path):
        # Forward-compatibility check: with `partial_success` the merge gate
        # must still proceed once every spawned branch is terminal. Currently
        # all instances complete successfully, but the gate uses terminal
        # counts so a future per-branch failure path will be observable.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "echo placeholder"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                        "policy": "partial_success",
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-dyn-partial")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: ("alpha\nbeta", None),
        ):
            run_pipeline("pipe-dyn-partial", pipeline_path, tmp_path, store)

        merge_rows = store.get_instance_rows("pipe-dyn-partial", "sync")
        assert len(merge_rows) == 1
        assert merge_rows[0]["status"] == "complete"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-016 AC-004: demo round-trip
# ---------------------------------------------------------------------------


_REPO_ROOT = Path(__file__).parent.parent.parent
_DEMO_PIPELINES = _REPO_ROOT / "demo" / "pipelines"


class TestDemoUserInvocableRoundTrip:
    """AC-004: demo includes a user_invocable: false subpipeline invoked by a parent."""

    def test_sub_validate_demo_marked_user_invocable_false(self) -> None:
        # sub-validate.yaml is the engine-loadable child; verify the engine
        # parses the flag value through PipelineConfig.user_invocable.
        config = load_pipeline_config(_DEMO_PIPELINES / "sub-validate.yaml")
        assert config.user_invocable is False

    def test_development_demo_invokes_sub_validate_as_subpipeline(self) -> None:
        # Verify the YAML declares no user_invocable override (default True) and
        # contains a pipeline-type node referencing sub-validate.
        raw = yaml.safe_load((_DEMO_PIPELINES / "development.yaml").read_text())
        pipeline_section = raw["pipeline"]
        assert "user_invocable" not in pipeline_section
        nodes = pipeline_section["nodes"]
        pipeline_refs = {
            node.get("pipeline") for node in nodes.values() if node.get("type") == "pipeline"
        }
        assert "sub-validate" in pipeline_refs

    def test_demo_development_pipeline_parses_interactive_nodes(self) -> None:
        # AC-005 (updated for REQ-PIPELINE-027): load_pipeline_config parses the demo
        # pipeline containing interactive: true nodes without raising, confirming the
        # reviewer will not flag them as parse-error. Three HITL gates are present:
        # describe (text), approve (choice), and review (text) — the e2e scenarios
        # (happy_path, review_reject) drive each in turn.
        config = load_pipeline_config(_DEMO_PIPELINES / "development.yaml")
        interactive_nodes = {n.id for n in config.nodes if n.interactive is True}
        assert interactive_nodes == {"describe", "approve", "review"}


# ---------------------------------------------------------------------------
# REQ-PIPELINE-018: HITL annotation parsing and scan
# ---------------------------------------------------------------------------


class TestInteractiveFlagParsing:
    """interactive flag is parsed on script and agent nodes (AC-001)."""

    def test_interactive_true_on_script_node(self, tmp_path):
        raw = _minimal_pipeline(
            {"ask": {"type": "script", "script": "echo hi", "interactive": True}}
        )
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.interactive is True

    def test_interactive_false_on_agent_node(self, tmp_path):
        _write_contract(tmp_path, "my-agent")
        raw = _minimal_pipeline(
            {"ask": {"type": "agent", "contract": "my-agent", "interactive": False}}
        )
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.interactive is False

    def test_interactive_defaults_to_false(self, tmp_path):
        raw = _minimal_pipeline({"ask": {"type": "script", "script": "echo hi"}})
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.interactive is False

    def test_interactive_on_logic_node_rejected(self, tmp_path):
        _write_contract(tmp_path, "my-logic")
        raw = _minimal_pipeline(
            {
                "branch": {
                    "type": "agent_router",
                    "contract": "my-logic",
                    "additional_context": "choose",
                    "interactive": True,
                }
            }
        )
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError):
            load_pipeline_config(path, workspace_root=tmp_path)

    def test_interactive_non_boolean_rejected(self, tmp_path):
        raw = _minimal_pipeline(
            {"ask": {"type": "script", "script": "echo hi", "interactive": "yes"}}
        )
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError):
            load_pipeline_config(path, workspace_root=tmp_path)


class TestInterpolateInputsFlagParsing:
    """interpolate_inputs flag is parsed on agent nodes only (REQ-PIPELINE-065 AC-001/AC-002)."""

    def test_true_on_agent_node(self, tmp_path):
        _write_contract(tmp_path, "my-agent")
        raw = _minimal_pipeline(
            {
                "ask": {
                    "type": "agent",
                    "contract": "my-agent",
                    "interpolate_inputs": True,
                    "input": {"text": "${nodes.begin.output}"},
                }
            }
        )
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.interpolate_inputs is True

    def test_defaults_to_false(self, tmp_path):
        _write_contract(tmp_path, "my-agent")
        raw = _minimal_pipeline({"ask": {"type": "agent", "contract": "my-agent"}})
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.interpolate_inputs is False

    def test_on_script_node_rejected(self, tmp_path):
        raw = _minimal_pipeline(
            {"ask": {"type": "script", "script": "echo hi", "interpolate_inputs": True}}
        )
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError):
            load_pipeline_config(path, workspace_root=tmp_path)

    def test_on_logic_node_rejected(self, tmp_path):
        _write_contract(tmp_path, "my-logic")
        raw = _minimal_pipeline(
            {
                "branch": {
                    "type": "agent_router",
                    "contract": "my-logic",
                    "additional_context": "choose",
                    "interpolate_inputs": True,
                }
            }
        )
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError):
            load_pipeline_config(path, workspace_root=tmp_path)

    def test_non_boolean_rejected(self, tmp_path):
        _write_contract(tmp_path, "my-agent")
        raw = _minimal_pipeline(
            {
                "ask": {
                    "type": "agent",
                    "contract": "my-agent",
                    "interpolate_inputs": "yes",
                }
            }
        )
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError):
            load_pipeline_config(path, workspace_root=tmp_path)


class TestInteractiveFlagValidation:
    """REQ-PIPELINE-027 AC-001: startup validation for interactive flag."""

    def test_interactive_script_node_passes_validation(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "ask": {
                        "type": "script",
                        "interactive": True,
                        "script": "echo hi",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.interactive is True


class TestScanHitlDescriptors:
    """scan_hitl_descriptors returns empty list — interactive nodes are dynamic (REQ-PIPELINE-027)."""

    def test_returns_empty_list_for_all_pipelines(self, tmp_path):
        # With REQ-PIPELINE-027, interactive nodes emit prompts dynamically.
        # No static pre-enumeration is possible.
        raw = _minimal_pipeline(
            {
                "ask": {
                    "type": "script",
                    "interactive": True,
                    "script": "echo hi",
                }
            }
        )
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        assert scan_hitl_descriptors(config) == []

    def test_empty_pipeline_returns_empty_list(self, tmp_path):
        raw = _minimal_pipeline({})
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        assert scan_hitl_descriptors(config) == []


class TestHitlTypeRejection:
    """type: hitl is rejected at registration with structured error (AC-001)."""

    def test_type_hitl_rejected_with_field_annotation(self, tmp_path):
        raw = _minimal_pipeline(
            {
                "gate": {
                    "type": "hitl",
                    "hitl": {"input_id": "g", "label": "Go?", "type": "text"},
                }
            }
        )
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(path, workspace_root=tmp_path)
        msg = str(exc_info.value)
        assert "type: hitl was removed" in msg
        assert "field=type" in msg
        assert "interactive: true" in msg

    def test_type_hitl_error_references_script_and_agent_forms(self, tmp_path):
        raw = _minimal_pipeline({"gate": {"type": "hitl"}})
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(path, workspace_root=tmp_path)
        msg = str(exc_info.value)
        assert "type: script + interactive: true" in msg
        assert "type: agent + interactive: true" in msg


# ---------------------------------------------------------------------------
# REQ-PIPELINE-017 AC-007: demo pipeline exercises the dynamic fan-out
# ---------------------------------------------------------------------------


_EXAMPLE_PIPELINES = _REPO_ROOT / "packs" / "reference" / "pipelines"


class TestDynamicFanOutDemo:
    """The reference pack's fan-out examples are the demo's fan-out surface.

    `demo/pipelines/` carried duplicate `fanout-merge*.yaml` variants of these
    same constructs; they were removed in favour of the single-construct
    reference pipelines, which the demo installs into its workspace -- installing
    the pack is what registers them.
    """

    def test_dynamic_demo_pipeline_parses(self) -> None:
        config = load_pipeline_config(_EXAMPLE_PIPELINES / "example-fan-out-dynamic.yaml")
        regions = next(n for n in config.nodes if n.id == "regions")
        assert regions.type == NodeType.FAN_OUT
        assert regions.fan_out_config is not None
        assert regions.fan_out_config.dynamic is True
        assert regions.fan_out_config.items == []
        assert regions.input_map == {"upstream_output": "${nodes.producer.output}"}

    def test_dynamic_demo_pipeline_runs_end_to_end(self, tmp_path) -> None:
        # Copy the example into an isolated workspace so the engine resolves
        # it the same way it does from the deployed demo workspace. The
        # producer node runs an inline command, so no sidecar script is needed.
        workspace = tmp_path / "workspace"
        pipeline_dir = workspace / "packs" / "reference" / "pipelines"
        pipeline_dir.mkdir(parents=True)
        pipeline_dst = pipeline_dir / "example-fan-out-dynamic.yaml"
        pipeline_dst.write_bytes((_EXAMPLE_PIPELINES / "example-fan-out-dynamic.yaml").read_bytes())
        _write_model_mapping(workspace)

        store = _make_store(workspace)
        _register(store, "pipe-demo-dynamic")

        run_pipeline(
            "pipe-demo-dynamic",
            pipeline_dst,
            workspace,
            store,
        )

        record = store.get_pipeline("pipe-demo-dynamic")
        assert record["status"] == "complete"

        # REQ-PIPELINE-029: state rows key by uuid (storage key), not short ID.
        # Resolve each short ID to its declared uuid for the lookup.
        cfg = load_pipeline_config(pipeline_dst)
        storage_keys = {n.id: (n.uuid or n.id) for n in cfg.nodes}

        regions_rows = store.get_instance_rows("pipe-demo-dynamic", storage_keys["regions"])
        assert [row["output"] for row in regions_rows] == ["alpha", "beta"]
        assert all(row["status"] == "complete" for row in regions_rows)
        sync_rows = store.get_instance_rows("pipe-demo-dynamic", storage_keys["sync"])
        assert len(sync_rows) == 1 and sync_rows[0]["status"] == "complete"

    def test_static_demo_pipeline_unchanged(self) -> None:
        # AC-007: the static fan-out reference must remain operative.
        config = load_pipeline_config(_EXAMPLE_PIPELINES / "example-fan-out-static.yaml")
        regions = next(n for n in config.nodes if n.id == "regions")
        assert regions.fan_out_config is not None
        assert regions.fan_out_config.dynamic is False
        assert regions.fan_out_config.items == ["alpha", "beta"]


class TestExamplePackPipelines:
    """Every example pipeline must parse cleanly so the pack can be deployed.

    The reference pack ships one minimal pipeline per node construct
    (FB-008). The TRD's "Demo Is the Living Reference" rule binds future
    contributors to keep these pipelines parseable as the schema evolves.
    """

    _EXPECTED_TYPES: dict[str, NodeType] = {
        "example-start.yaml": NodeType.START,
        "example-concurrency-key.yaml": NodeType.START,
        "example-watch.yaml": NodeType.WATCH,
        "example-conditional-watchdog.yaml": NodeType.WATCH,
        "example-script.yaml": NodeType.SCRIPT,
        # REQ-PIPELINE-125: a script node's `reference:` text, which the Agent Watchdog repairs
        # the node with, and the pipeline that patches a failed node with it.
        "example-script-reference.yaml": NodeType.SCRIPT,
        "example-script-reference-patch.yaml": NodeType.SCRIPT,
        # Isolates the pipeline-level `schedule:` block: the server registers the
        # cron expression the pipeline declares in its own YAML.
        "example-schedule.yaml": NodeType.SCRIPT,
        "example-typed-outputs.yaml": NodeType.SCRIPT,
        # Isolates the `command:` field (REQ-EXTENSION-027 AC-003): a script
        # node names a command directly instead of an inline body or a
        # script-file reference; the engine decodes resolved inputs into the
        # environment and parses the command's declared NAME=VALUE stdout.
        "example-command-node.yaml": NodeType.SCRIPT,
        # Agent `prompt_file:` construct: also e2e-covered under `mock` at
        # packs/reference/tests/example-agent-prompt-file.yaml. This entry
        # only asserts parsing/node-type.
        "example-agent-prompt-file.yaml": NodeType.AGENT,
        # Isolates additional_context delivery to a genuinely-executed script
        # node via the ARTALIZED_ADDITIONAL_CONTEXT env var; the value references
        # an upstream node's output, resolved before delivery.
        "example-script-additional-context.yaml": NodeType.SCRIPT,
        # Isolates `interpreter: platform` (REQ-PIPELINE-139): a script file that
        # imports the platform runs under the engine's own interpreter.
        "example-script-interpreter.yaml": NodeType.SCRIPT,
        "example-workflow.yaml": NodeType.AGENT,
        "example-interactive-agent.yaml": NodeType.AGENT,
        # Isolates the interactive + streaming combination (REQ-PIPELINE-059):
        # an interactive: true agent node whose binding also sets
        # streaming: true, so its reasoning/tool-call activity streams live
        # between human_input turns while staying out of the run monitor's
        # HITL conversation timeline (surfaced via the "Show reasoning" toggle).
        "example-interactive-agent-streaming.yaml": NodeType.AGENT,
        "example-inline-prompt.yaml": NodeType.AGENT,
        # Isolates the per-binding `streaming` runtime mode (REQ-PIPELINE-058):
        # a non-interactive agent node under a streaming-enabled mock binding.
        "example-agent-streaming.yaml": NodeType.AGENT,
        # Isolates the node `side_effects` field and node replay (REQ-PIPELINE-108):
        # a sampled agent node and a deterministic script node, both `side_effects: none`.
        "example-replay.yaml": NodeType.AGENT,
        # Isolates the per-binding `thinking_budget_tokens` runtime mode (AC-006):
        # a non-interactive agent node under a mock binding that enables extended
        # thinking; the mock workflow scripts `[thinking] ` reasoning lines.
        "example-agent-thinking.yaml": NodeType.AGENT,
        "example-agent-router.yaml": NodeType.AGENT_ROUTER,
        # Isolates the pipeline's own named exercises (REQ-PLATFORM-060): a
        # `logic` router whose sibling `example-exercises.exercises.json`
        # declares one exercise per branch plus one mode asserted by checks.
        "example-exercises.yaml": NodeType.AGENT_ROUTER,
        # Isolates an n-ary mutually-exclusive alternative-path region
        # (REQ-EXTENSION-039): a `logic` selector with three-or-more branch
        # targets, rejoined by a `converge` merge afterwards -- contrast
        # `example-agent-router.yaml` immediately above, whose two branches are each
        # a dead end with no merge.
        "example-alternative-path-nary.yaml": NodeType.AGENT_ROUTER,
        "example-hitl.yaml": NodeType.SCRIPT,
        "example-pipeline-nested.yaml": NodeType.PIPELINE,
        # Isolates the pack-qualified, cross-pack nested reference: the same
        # `pipeline` node type, targeting `noop:test` -- a different pack's
        # pipeline, addressed by pack rather than searched for by bare name.
        "example-pipeline-nested-cross-pack.yaml": NodeType.PIPELINE,
        # Isolates the subpipeline I/O boundary (REQ-PIPELINE-030): a call-site
        # `inputs:` map in all three accepted forms, and a downstream read of
        # the target's declared `outputs:` return value.
        "example-subpipeline-io.yaml": NodeType.PIPELINE,
        # Isolates the top-level `provenance:` block (REQ-EXTENSION-047): a
        # generated pipeline's declared generator, sources and backport
        # handler; the body is a plain script node.
        "example-provenance.yaml": NodeType.SCRIPT,
        # The inert backport handler `example-provenance` names -- honours the
        # backport contract (inputs `diff`/`findings_entry`, outputs
        # `source_changes`/`overlay`/`status`) on a single script node.
        "example-backport-handler.yaml": NodeType.SCRIPT,
        "example-fan-out-static.yaml": NodeType.FAN_OUT,
        "example-fan-out-dynamic.yaml": NodeType.FAN_OUT,
        # Isolates the fan-out `outputs:` aggregation block and the optional
        # `as:` named iteration scope (REQ-PIPELINE-031): an interior node runs
        # per branch and its output is collected into an ordered list a
        # parent-side node consumes.
        "example-fan-out-aggregation.yaml": NodeType.FAN_OUT,
        # Isolates the fan-out `concurrency: sequential` field (REQ-BUG-035): the
        # branches run one at a time in item order and `fail_fast` leaves the
        # later branches not started.
        "example-fan-out-sequential.yaml": NodeType.FAN_OUT,
        # Isolates the fan-out `concurrency: parallel` dispatch (REQ-PIPELINE-138): the
        # branches run at the same time up to `max_parallel`, shown by overlapping node runs.
        "example-fan-out-parallel.yaml": NodeType.FAN_OUT,
        # Isolates a `retry:` block on a node inside a fan-out branch (REQ-BUG-044): one
        # branch retries on its own count while the other settles on its first attempt.
        "example-fan-out-branch-retry.yaml": NodeType.FAN_OUT,
        # Isolates the fan-out interior `pipeline` node (REQ-PIPELINE-062
        # AC-001): a call-site `inputs:` block resolves `${item.*}` for the
        # active branch before the sub-pipeline is invoked, and its declared
        # `outputs:` participate in the fan-out's own aggregation.
        "example-fan-out-interior-pipeline.yaml": NodeType.FAN_OUT,
        # Isolates the fan-out interior `agent` node (REQ-PIPELINE-062
        # AC-002/AC-003): each branch's agent instance writes `write_output`
        # to a branch-qualified variable-store scope via a branch-qualified
        # `ARTALIZED_NODE_ID`.
        "example-fan-out-interior-agent.yaml": NodeType.FAN_OUT,
        "example-merge.yaml": NodeType.MERGE,
        # Isolates the pipeline-level `inputs:` construct (REQ-PIPELINE-035):
        # external inputs incl. a choice with a default, referenced via
        # `${pipeline.*}` from a script node (bug-002 / bug-003 surface).
        "example-inputs.yaml": NodeType.SCRIPT,
        "example-line-of-work-plan.yaml": NodeType.SCRIPT,
        "example-line-of-work-build.yaml": NodeType.SCRIPT,
        # Isolates the dedicated pipeline configuration file (REQ-PIPELINE-055):
        # a co-located `example-config.config.json` sibling declaring one
        # operator-tunable setting, referenced via `${config.strategy}` from a
        # script node.
        "example-config.yaml": NodeType.SCRIPT,
        # Isolates the pipeline-level `context:` construct (REQ-UI-063): a
        # single declared InvocationContext field (`branch`), referenced via
        # `${pipeline.branch}` from a script node.
        "example-context.yaml": NodeType.SCRIPT,
        # Isolates the project overlay (REQ-PIPELINE-120): an agent pipeline a
        # committed `.artalized/overlays/` file layers MCP servers and tools onto.
        "example-project-overlay.yaml": NodeType.AGENT,
        # Isolates the `context_sources` presets (REQ-PIPELINE-124): agent nodes
        # that load named project-context presets, declared per node and per pipeline.
        "example-context-presets.yaml": NodeType.AGENT,
        # Isolates `optional_instruction_files` (REQ-PIPELINE-150): an isolated
        # agent node with one present and one absent optional file.
        "example-optional-instruction-files.yaml": NodeType.AGENT,
        # Isolates the declarative `when` gate (REQ-PIPELINE-021): a script node
        # gated on `config.enable_optional_stage == true`, whose falsy result
        # skips it and prunes its downstream descendant.
        "example-when.yaml": NodeType.SCRIPT,
        # Isolates the same `when: config.<key>` gate resolved against the
        # pipeline's own declared config scope instead of
        # `.artalized/config.json` (REQ-PIPELINE-055, REQ-EXTENSION-034): a
        # script node gated on `config.enable_preview_stage == true`, whose
        # sibling `example-when-config.config.json` ships the falsy default.
        "example-when-config.yaml": NodeType.SCRIPT,
        # Isolates the `when_false: continue` gate (REQ-PIPELINE-086): an
        # agent node gated on `config.enable_notification == true` whose
        # falsy result skips only that node, letting its downstream consumer
        # keep running with an empty placeholder in place of its output.
        "example-when-continue.yaml": NodeType.AGENT,
        # Isolates the pipeline-level `state_probe:` block (REQ-PIPELINE-136): a script
        # probe reports where the work stands and the entry plan assumes a done node.
        "example-state-probe.yaml": NodeType.SCRIPT,
        # Isolates the declared run result: a `result: true` sink whose output
        # is the run result `artalized run` prints at completion.
        "example-result.yaml": NodeType.SCRIPT,
        # Isolates the node headline progress channel: a declarative
        # `headline:` field plus runtime appends to $ARTALIZED_HEADLINE_FILE.
        "example-headline.yaml": NodeType.SCRIPT,
        # Isolates the per-node `capabilities:` declaration: the same probe on
        # two script nodes, one declaring network egress plus a named credential
        # and one declaring nothing, so a conveyed grant and its absence are
        # visible side by side.
        "example-capabilities.yaml": NodeType.SCRIPT,
        # Isolates the `publish_branch` and `fetch_origin` capabilities: a script
        # node declaring one branch publishes it through the engine's git broker,
        # a node declaring nothing is refused by name, and a fetch-only node lists
        # the origin (REQ-SECURITY-012).
        "example-publish-branch.yaml": NodeType.SCRIPT,
        # Isolates `capabilities.credentials` on an `agent` node: the same job
        # on two agent nodes, one declaring `credentials: [GH_TOKEN]` and one
        # declaring nothing (the only kind an agent node may declare).
        "example-agent-credentials.yaml": NodeType.AGENT,
        # Isolates the pipeline-level `watchdog:` block (REQ-PIPELINE-060): an
        # unhandled runtime failure (deploy) is recovered by the bound Agent
        # Watchdog skill, and the run proceeds to announce instead of failing.
        "example-agent-watchdog.yaml": NodeType.SCRIPT,
        # Isolates the `watchdog:` block bound to a repair PIPELINE instead of a
        # skill (REQ-EXTENSION-084): the bound pipeline publishes a patched
        # copy of the failed script and the engine re-runs the node from it.
        "example-watchdog-repair.yaml": NodeType.SCRIPT,
        # The repair pipeline `example-watchdog-repair` binds: it declares the
        # inputs the engine passes and publishes the patched copy.
        "example-watchdog-patch.yaml": NodeType.SCRIPT,
        # Isolates a repair pipeline's final verdict (REQ-PIPELINE-133) and the
        # repair pipeline it binds, which returns the verdict.
        "example-watchdog-final-verdict.yaml": NodeType.SCRIPT,
        "example-watchdog-final-verdict-repair.yaml": NodeType.SCRIPT,
        # Isolates the watchdog block's `integration:` field (REQ-PIPELINE-123),
        # the finding-writing repair pipeline it binds and the stand-in
        # integration pipeline it names.
        "example-watchdog-integration.yaml": NodeType.SCRIPT,
        "example-watchdog-finding-patch.yaml": NodeType.SCRIPT,
        "example-watchdog-integrate.yaml": NodeType.SCRIPT,
        # Isolates the same repair-pipeline binding when the broken file is a
        # HELPER script the failed node's wrapper runs through the pack root
        # (REQ-PIPELINE-099), and the minimal repair pipeline it binds.
        "example-watchdog-helper-repair.yaml": NodeType.SCRIPT,
        "example-watchdog-helper-patch.yaml": NodeType.SCRIPT,
        # Isolates the `review` node and the `produces:` output contract
        # (REQ-PIPELINE-051): a producer declares both an in-band output and a
        # declared out-of-band side-effect path, and a downstream `review`
        # node gates it — approving routes the output on, rejecting re-runs
        # the producer with feedback and re-opens a fresh review turn.
        "example-review.yaml": NodeType.REVIEW,
        # Isolates `produces.decision_form` (REQ-PIPELINE-129): a typed-rows
        # producer declares the form and a downstream `review` node renders
        # it, so the reviewer approves with per-row edits.
        "example-decision-form.yaml": NodeType.REVIEW,
        # Isolates `interpolate_inputs:` (REQ-PIPELINE-065): two sibling
        # inline-prompt agent nodes fed the identical upstream output, one
        # with `interpolate_inputs: true` (its resolved value is embedded
        # directly into the prompt, no read_input round trip) and one
        # omitting the field (the pre-existing read_input default) -- both
        # modes coexist on the same pipeline with no code change between
        # runs.
        "example-interpolated-inputs.yaml": NodeType.AGENT,
        # REQ-PIPELINE-078: an agent node in a shared-context session names
        # its base session via `base_session:`, forking a fresh session from
        # a named prior turn instead of resuming linearly.
        "example-base-session.yaml": NodeType.AGENT,
        # REQ-PIPELINE-083: fan-out branches and a summary fork one prepared
        # base session (`context: fork`), in an `agent_environment: isolated`
        # pipeline whose agent nodes each declare their own `tools:`.
        "example-fork-session.yaml": NodeType.AGENT,
        # REQ-PIPELINE-085: an isolated pipeline declares the MCP servers and
        # instruction files its nodes load back in; one node inherits the
        # pipeline-level lists and one replaces them.
        "example-isolated-context.yaml": NodeType.AGENT,
        # REQ-PIPELINE-079: a `pipeline` node hands its own `base_session`
        # down across the nested-run boundary to a callee that declares
        # receiving it as a `type: session, source: caller` input. The callee
        # itself (example-pipeline-base-session-callee) lives at the
        # workspace level under demo/pipelines/ -- like `example-pipeline-
        # nested`'s target `sub-validate`, a `pipeline:` node reference only
        # resolves against `.artalized/pipelines/`, never a sibling pack's
        # own pipelines/ directory -- so it is covered by
        # test_demo_pack_pipelines.py's glob instead of this table.
        "example-pipeline-base-session.yaml": NodeType.PIPELINE,
        # Isolates the `invoke:` CLI-args template and the
        # `outputs.<name>: "stdout"` shorthand (REQ-PIPELINE-034
        # AC-002/AC-003/AC-005): scalar `{name}` interpolation and
        # `{name[*]}` list expansion rendered into a script's argv.
        "example-invoke.yaml": NodeType.SCRIPT,
        # Isolates the `context: shared` construct (REQ-EXTENSION-033
        # AC-002/AC-004): a chain of agent nodes where the second resumes the
        # first's own session instead of starting a fresh one.
        "example-shared-session.yaml": NodeType.AGENT,
        # Isolates the node-bundle `fragment:` reference (doc/fragment-
        # contract.md): an agent node whose bundle names a resolved-fragment
        # path instead of embedding its text; the engine resolves it under
        # the workspace's own `.acme/fragments/` at startup.
        # Isolates the cross-pack call into a generated pack (REQ-PLATFORM-077): a pipeline
        # node whose `pipeline:` names `reference-generated:hello`.
        "example-generated-pack.yaml": NodeType.PIPELINE,
        # Isolates the node-level bounded `retry:` block (REQ-EXTENSION-026
        # AC-001): a deciding node re-enters an upstream region a bounded
        # number of times while its own typed output stays truthy, each
        # attempt visible as its own `node_runs` row.
        "example-bounded-retry.yaml": NodeType.SCRIPT,
        # Isolates the node-level `delivery_verdict:` declaration
        # (REQ-PIPELINE-112): a deciding script node reports `verdict=fail`
        # through its own declared outputs, so the run ends `incomplete`
        # instead of `completed` while the nodes after it still run.
        "example-delivery-verdict.yaml": NodeType.SCRIPT,
        # REQ-PIPELINE-126: an empty dynamic fan-out is zero branches, a script
        # routes on its exit code and returns typed outputs, a gate takes its
        # declared `non_interactive:` outcome, a node ends the run with
        # `ends_run:` and an agent node starts in its own `working_directory:`.
        "example-fan-out-empty.yaml": NodeType.FAN_OUT,
        "example-script-routing-typed.yaml": NodeType.SCRIPT,
        "example-non-interactive-gate.yaml": NodeType.SCRIPT,
        "example-ends-run.yaml": NodeType.SCRIPT,
        # REQ-PIPELINE-127: the same ending conditioned on the node's own routing channel.
        "example-ends-run-when.yaml": NodeType.SCRIPT,
        # REQ-PIPELINE-135: a `pipeline` node captures the declared ending of its
        # callee (`capture_ending:`) and the caller continues; the uncaptured
        # caller and the callee that ends `halted` complete the isolation.
        "example-pipeline-capture-ending.yaml": NodeType.PIPELINE,
        "example-pipeline-capture-ending-uncaptured.yaml": NodeType.PIPELINE,
        "example-pipeline-capture-ending-callee.yaml": NodeType.SCRIPT,
        "example-working-directory.yaml": NodeType.AGENT,
        # Isolates the deterministic edge condition (REQ-EXTENSION-026
        # AC-002): an `input:` map entry's object form `{from, when}` gates a
        # consumer's edge on an upstream node's own typed output at
        # edge-traversal time, needing no model call.
        "example-conditional-edge.yaml": NodeType.SCRIPT,
        "example-model-when.yaml": NodeType.AGENT,
        # Isolates the `required` edge (REQ-EXTENSION-148): the later nodes of an
        # untaken choice arm are skipped with the arm's first node although they also
        # read a live node before the choice.
        "example-required-edge.yaml": NodeType.SCRIPT,
        # Isolates the element-constrained agent output and the per-node
        # output-retry ceiling (REQ-EXTENSION-036): a contract whose list
        # output declares `items: {type: string, pattern: ...}` so a prose
        # element is rejected at the producing node, on an agent node
        # carrying `retry_budget:` -- the output-schema re-prompt ceiling,
        # distinct from the region `retry:` block above.
        "example-output-retry-budget.yaml": NodeType.AGENT,
        # REQ-UI-102: a pipeline-level external input with no declared
        # default, the always-reproducible case for the launcher's refusal.
        "example-required-input.yaml": NodeType.SCRIPT,
        # Isolates the optional `cache_ttl:` field on an agent node, at both
        # the pipeline and node level (REQ-PIPELINE-088): a `shared` node
        # overrides the pipeline-level default, a `fork` and a second
        # `shared` node both inherit it, resolving to the same value through
        # two different injected env vars depending on `context:`.
        "example-cache-ttl.yaml": NodeType.AGENT,
        "example-pipeline-model.yaml": NodeType.AGENT,
        "example-single-shot.yaml": NodeType.AGENT,
        "example-single-shot-caching.yaml": NodeType.AGENT,
        # Isolates `output_delivery: final_message` (REQ-PIPELINE-116): an
        # agent node returns its declared outputs in one fenced json block
        # ending its final message, beside a sibling in the default
        # write_output mode, both declaring the same typed outputs.
        "example-final-message-outputs.yaml": NodeType.AGENT,
        # Isolates prompt-cache lapse detection on a `shared` resume
        # (REQ-PIPELINE-089), beside a `fresh` node that is never checked.
        "example-cache-lapse.yaml": NodeType.AGENT,
        # The pipeline a deep audit (REQ-PIPELINE-152) is planned for: a
        # watchdog-recovered script, one marked agent node and a nested
        # noop:test sub-run on the mock binding.
        "example-deep-audit.yaml": NodeType.AGENT,
        # Isolates config regions and substitution sites in instruction text
        # (REQ-PIPELINE-143).
        "example-prompt-regions.yaml": NodeType.AGENT,
        # Isolates the `batch:` field on a single-shot agent node (REQ-PIPELINE-131).
        "example-batch.yaml": NodeType.AGENT,
        # Isolates engine-provided and list-valued settings (REQ-PIPELINE-144).
        "example-engine-settings.yaml": NodeType.AGENT,
        # Isolates a `when:` conjunction of conditions (REQ-PIPELINE-142).
        "example-when-conjunction.yaml": NodeType.SCRIPT,
        # Isolates a setting resolved from a workspace file (REQ-PIPELINE-141).
        "example-workspace-config.yaml": NodeType.SCRIPT,
        # Isolates a retry budget that follows a setting (REQ-PIPELINE-145).
        "example-retry-budget-setting.yaml": NodeType.SCRIPT,
    }

    @pytest.mark.parametrize(
        "filename,expected_type",
        sorted(_EXPECTED_TYPES.items()),
    )
    def test_example_pipeline_parses(self, filename: str, expected_type: NodeType) -> None:
        config = load_pipeline_config(_EXAMPLE_PIPELINES / filename)
        assert any(n.type == expected_type for n in config.nodes), (
            f"{filename} did not declare a node of expected type {expected_type}"
        )

    def test_static_example_declares_inline_items(self) -> None:
        config = load_pipeline_config(_EXAMPLE_PIPELINES / "example-fan-out-static.yaml")
        regions = next(n for n in config.nodes if n.id == "regions")
        assert regions.fan_out_config is not None
        assert regions.fan_out_config.dynamic is False
        assert regions.fan_out_config.items == ["alpha", "beta"]

    def test_dynamic_example_omits_items(self) -> None:
        config = load_pipeline_config(_EXAMPLE_PIPELINES / "example-fan-out-dynamic.yaml")
        regions = next(n for n in config.nodes if n.id == "regions")
        assert regions.fan_out_config is not None
        assert regions.fan_out_config.dynamic is True
        assert regions.fan_out_config.items == []
        assert regions.input_map == {"upstream_output": "${nodes.producer.output}"}


class TestScriptAdditionalContextDelivery:
    """End-to-end delivery of a script node's additional_context (REQ-PIPELINE-049).

    Complements the runner-level unit coverage in test_runner.py: these drive the
    full engine so the reference-resolution -> exec-node -> subprocess seam is
    exercised, and assert the fail-fast startup validation for an unresolvable
    reference (AC-004) is the same locus that already guards input_map refs.
    """

    def test_resolved_refs_delivered_to_executed_script(self, tmp_path):
        # AC-002: ${nodes.<id>.output} and ${pipeline.<var>} inside a script
        # node's additional_context are resolved before delivery, so the script
        # (which echoes the env var) sees concrete values, not raw templates.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "printf up-val",
                        "outputs": {"value": "stdout"},
                    },
                    "consume": {
                        "type": "script",
                        "script": 'printf "ctx=%s" "$ARTALIZED_ADDITIONAL_CONTEXT"',
                        "additional_context": "${nodes.produce.value}|${pipeline.env}",
                        "input": {"upstream_output": "${nodes.produce.value}"},
                    },
                },
                variables={"env": "prod"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-ac-deliver")

        run_pipeline("pipe-ac-deliver", pipeline_path, tmp_path, store)

        assert store.get_node_output("pipe-ac-deliver", "consume") == "ctx=up-val|prod"

    def test_absent_additional_context_leaves_script_unchanged(self, tmp_path):
        # AC-001: with no additional_context declared, the variable is not
        # injected — the script observes it as unset.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "run": {
                        "type": "script",
                        "script": 'printf "%s" "${ARTALIZED_ADDITIONAL_CONTEXT-UNSET}"',
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-ac-absent")

        run_pipeline("pipe-ac-absent", pipeline_path, tmp_path, store)

        assert store.get_node_output("pipe-ac-absent", "run") == "UNSET"

    def test_unresolvable_ref_fails_fast_at_startup(self, tmp_path):
        # AC-004: an unresolvable ${...} in a script node's additional_context is
        # rejected at startup by the same validation locus as input_map refs,
        # never mid-run.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "additional_context": "${nodes.ghost.output}",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "ghost" in message
        assert "additional_context" in message


_ARTALIZED_PIPELINES = _REPO_ROOT / "packs" / "artalized" / "pipelines"


class TestArtalizedPackChatPipeline:
    """The artalized native pack's general-purpose conversational chat pipeline.

    Unlike the reference pack's `example-interactive-agent` (a scripted
    mock-only mechanism demo), `chat.yaml` declares no `binding_profile:`
    override, so it resolves to the real `default` profile out of the box.
    """

    def test_chat_pipeline_topology(self) -> None:
        pipeline_path = _ARTALIZED_PIPELINES / "chat.yaml"
        config = load_pipeline_config(pipeline_path)

        raw = yaml.safe_load(pipeline_path.read_text())
        assert raw["pipeline"]["pack"] == "artalized/artalized"

        assert config.id == "chat"
        assert config.user_invocable is True
        # AC-002: no static mock override in the YAML -- absence normalizes to
        # the real "default" binding profile at startup.
        assert config.binding_profile == "default"
        # AC-004: no trigger-time inputs declared -- starts with zero setup.
        assert config.inputs == {}

        begin = next(n for n in config.nodes if n.id == "begin")
        assert begin.type == NodeType.START

        chat = next(n for n in config.nodes if n.id == "chat")
        assert chat.type == NodeType.AGENT
        assert chat.interactive is True
        assert chat.contract == "chat"
        # AC-006: pinned to a summarized-display model so extended thinking is
        # actually surfaced (opus-tier returns empty thinking blocks).
        assert chat.model == "sonnet"

    def test_chat_pipeline_validates_in_deployed_workspace(self, tmp_path: Path) -> None:
        """AC-001/AC-002: the pipeline validates against the real `default`
        profile in a workspace that installed no pack, proving the co-located
        node bundle and binding layer resolve from the platform -- not merely
        that the YAML parses.
        """
        deploy_workspace(workspace_root=tmp_path)
        # AC-006: the chat node pins `model: sonnet`, so the deployment must carry
        # a model mapping resolving it (a real deployment ships one; the acme
        # pack already establishes this `sonnet` convention).
        _write_model_mapping(tmp_path)

        # Raises PipelineStartupError on any validation failure.
        config = validate_pipeline_startup(tmp_path, _ARTALIZED_PIPELINES / "chat.yaml")
        chat = next(n for n in config.nodes if n.id == "chat")
        assert chat.skill == "artalized:chat"

    def test_chat_pipeline_validates_under_mock_profile(self, tmp_path: Path) -> None:
        """The `mock` profile (used only by the e2e test scenario) also
        validates, proving the mock binding + scripted workflow are wired
        correctly for deterministic CI coverage of the multi-turn dialogue.
        """
        deploy_workspace(workspace_root=tmp_path)
        # AC-006: the chat node pins `model: sonnet` (validated regardless of the
        # binding profile), so the deployment must carry a resolving model mapping.
        _write_model_mapping(tmp_path)

        config = validate_pipeline_startup(
            tmp_path, _ARTALIZED_PIPELINES / "chat.yaml", binding_profile="mock"
        )
        chat = next(n for n in config.nodes if n.id == "chat")
        assert chat.skill == "mock:chat"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-028: Variable scope model and ${...} interpolation
# ---------------------------------------------------------------------------


def _query_run_variables(db_path: Path, run_id: str) -> dict[str, str]:
    """Return every `run_variables` row for *run_id* as `{"scope.key": value}`.

    Reconstructs the pre-REQ-PLATFORM-013 dotted-key shape (e.g.
    ``nodes.consumer.input.branch_name``) from the current `(scope, key)`
    columns so existing call sites' dict-lookup assertions are unaffected by
    the schema evolution. Callers that never pass an explicit `run_id` to
    `run_pipeline` have their variables scoped under `run_id == pipeline_id`
    (the engine's default-to-pipeline_id fallback), so passing the
    pipeline_id here still resolves correctly for those tests.
    """
    conn = _sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT scope, key, value FROM run_variables WHERE run_id = ?",
        (run_id,),
    ).fetchall()
    conn.close()
    return {f"{scope}.{key}": value for scope, key, value in rows}


class TestVariableScopeModel:
    """TC-001 through TC-007: three-tier variable scope (REQ-PIPELINE-028)."""

    # ------------------------------------------------------------------
    # TC-001: variables: block parsed; ${pipeline.*} resolves
    # ------------------------------------------------------------------

    def test_variables_block_parsed_into_config(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                variables={"branch": "main", "max_depth": "3"},
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.variables == {"branch": "main", "max_depth": "3"}

    def test_pipeline_variable_resolved_and_written_to_store(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": "echo entry",
                        "outputs": {"output": "stdout"},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "echo consumer",
                        "input": {
                            "branch_name": "${pipeline.branch}",
                            "upstream": "${nodes.entry.output}",
                        },
                    },
                },
                variables={"branch": "main"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "tc001-pipe")

        with patch("artalized_pipeline.engine.execute_node", side_effect=_schema_aware_execute()):
            run_pipeline("tc001-pipe", pipeline_path, tmp_path, store)

        variables = _query_run_variables(tmp_path / "state.db", "tc001-pipe")
        assert variables.get("nodes.consumer.input.branch_name") == "main"

    def test_initial_inputs_override_declared_variable(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${pipeline.branch}"},
                    }
                },
                variables={"branch": "default"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "tc001b-pipe")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "tc001b-pipe",
                pipeline_path,
                tmp_path,
                store,
                initial_inputs={"branch": "feature"},
            )

        variables = _query_run_variables(tmp_path / "state.db", "tc001b-pipe")
        assert variables.get("nodes.step.input.val") == "feature"

    # ------------------------------------------------------------------
    # TC-002: input: map resolves expressions before invocation
    # ------------------------------------------------------------------

    def test_input_map_resolved_before_invocation(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {
                        "type": "script",
                        "script": "echo hello",
                        "outputs": {"value": "stdout"},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "echo consumer",
                        "input": {"text": "${nodes.producer.value}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "tc002-pipe")

        with patch(
            "artalized_pipeline.engine.execute_node",
            return_value=(json.dumps({"value": "hello-output"}), None),
        ):
            run_pipeline("tc002-pipe", pipeline_path, tmp_path, store)

        variables = _query_run_variables(tmp_path / "state.db", "tc002-pipe")
        assert variables.get("nodes.consumer.input.text") == "hello-output"

    # ------------------------------------------------------------------
    # TC-003: Scope prefix validation
    # ------------------------------------------------------------------

    def test_valid_pipeline_scope_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${pipeline.key}"},
                    }
                },
                variables={"key": "v"},
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert config is not None

    def test_valid_nodes_scope_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"val": "${nodes.a.output}"},
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert config is not None

    def test_unrecognised_scope_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${secrets.api_key}"},
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "secrets" in str(exc_info.value).lower()

    def test_item_scope_accepted_inside_fan_out_branch(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "splitter": {
                        "type": "fan-out",
                        "items": ["a", "b"],
                    },
                    "worker": {
                        "type": "script",
                        "script": "echo work",
                        "input": {
                            "upstream": "${nodes.splitter.output}",
                            "scope_val": "${item.value}",
                        },
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert config is not None

    def test_item_scope_rejected_outside_fan_out(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${item.value}"},
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "item" in str(exc_info.value).lower()

    # ------------------------------------------------------------------
    # TC-004: Registration closure — unresolved references rejected
    # ------------------------------------------------------------------

    def test_missing_pipeline_variable_key_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${pipeline.undeclared}"},
                    }
                },
                variables={"declared": "x"},
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "undeclared" in str(exc_info.value)

    def test_missing_upstream_node_id_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${nodes.ghost.output}"},
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "ghost" in str(exc_info.value)

    def test_valid_multi_upstream_reference_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "left": {
                        "type": "script",
                        "script": "echo left",
                        "outputs": {"output": "stdout"},
                    },
                    "right": {
                        "type": "script",
                        "script": "echo right",
                        "outputs": {"output": "stdout"},
                    },
                    "merge_step": {
                        "type": "script",
                        "script": "echo merge",
                        "input": {
                            "from_left": "${nodes.left.output}",
                            "from_right": "${nodes.right.output}",
                        },
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert len(config.nodes) == 3

    # ------------------------------------------------------------------
    # TC-005: Resolved inputs written to variable store (AC-005)
    # ------------------------------------------------------------------

    def test_resolved_inputs_written_to_variable_store(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "src": {
                        "type": "script",
                        "script": "echo source",
                        "outputs": {"value": "stdout"},
                    },
                    "dst": {
                        "type": "script",
                        "script": "echo dest",
                        "input": {"upstream_output": "${nodes.src.value}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "tc005-pipe")

        with patch(
            "artalized_pipeline.engine.execute_node",
            return_value=(json.dumps({"value": "resolved-value"}), None),
        ):
            run_pipeline("tc005-pipe", pipeline_path, tmp_path, store)

        variables = _query_run_variables(tmp_path / "state.db", "tc005-pipe")
        assert "nodes.dst.input.upstream_output" in variables
        assert variables["nodes.dst.input.upstream_output"] == "resolved-value"

    # ------------------------------------------------------------------
    # TC-006: String input: form rejected; demos/packs migrated
    # ------------------------------------------------------------------

    def test_string_form_input_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a"},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": "a.output",
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "mapping" in str(exc_info.value).lower()

    def test_demo_pipelines_all_parse_with_new_form(self) -> None:
        demo_dir = _REPO_ROOT / "demo" / "pipelines"
        yaml_files = list(demo_dir.glob("*.yaml"))
        assert yaml_files, "No demo pipeline YAML files found"
        for path in yaml_files:
            load_pipeline_config(path)

    def test_pack_pipelines_all_parse_with_new_form(self) -> None:
        # bug fix: this list named a stale "example" directory that was
        # renamed to "reference" -- Path.glob() on a missing directory
        # silently yields nothing, so the reference pack's pipelines were
        # never actually parse-checked here (they are separately covered by
        # TestExamplePackPipelines, so this was a redundant-check gap, not
        # a total coverage gap). Corrected to the real directory name and
        # extended to cover the new artalized pack. The git-ops pack lives in
        # its own repository and is declared in .artalized/dependencies.json,
        # so it has no directory here.
        pack_dirs = [
            _REPO_ROOT / "packs" / "reference" / "pipelines",
            _REPO_ROOT / "packs" / "noop" / "pipelines",
            _REPO_ROOT / "packs" / "artalized" / "pipelines",
        ]
        for pipelines_dir in pack_dirs:
            yaml_files = list(pipelines_dir.glob("*.yaml"))
            assert yaml_files, f"No pipeline YAML files found under {pipelines_dir}"
            for path in yaml_files:
                load_pipeline_config(path)

    # ------------------------------------------------------------------
    # TC-007: AC-007 coverage matrix
    # ------------------------------------------------------------------

    def test_literal_only_inputs_no_expressions(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                variables={"key": "value"},
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        entry = next(n for n in config.nodes if n.id == "step")
        assert entry.input_map == {}

    def test_pipeline_scope_reference(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${pipeline.key}"},
                    }
                },
                variables={"key": "v"},
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        step = next(n for n in config.nodes if n.id == "step")
        assert step.input_map == {"val": "${pipeline.key}"}

    def test_single_node_reference(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"upstream_output": "${nodes.a.output}"},
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        b_node = next(n for n in config.nodes if n.id == "b")
        assert b_node.input_map == {"upstream_output": "${nodes.a.output}"}

    def test_multi_node_reference(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "left": {"type": "script", "script": "echo l", "outputs": {"output": "stdout"}},
                    "right": {
                        "type": "script",
                        "script": "echo r",
                        "outputs": {"output": "stdout"},
                    },
                    "sink": {
                        "type": "script",
                        "script": "echo s",
                        "input": {
                            "l": "${nodes.left.output}",
                            "r": "${nodes.right.output}",
                        },
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        sink = next(n for n in config.nodes if n.id == "sink")
        assert "l" in sink.input_map and "r" in sink.input_map

    def test_missing_reference_fails_registration(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"v": "${nodes.missing.output}"},
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_unrecognised_scope_fails_registration(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"v": "${env.HOME}"},
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "env" in str(exc_info.value).lower()

    def test_expression_in_additional_context_validated(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": "echo entry",
                        "outputs": {"output": "stdout"},
                    },
                    "writer": {
                        "type": "script",
                        "script": "echo write",
                        "additional_context": "Branch: ${pipeline.branch}",
                        "input": {"upstream_output": "${nodes.entry.output}"},
                    },
                },
                variables={"branch": "main"},
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        writer = next(n for n in config.nodes if n.id == "writer")
        assert "${pipeline.branch}" in writer.additional_context

    # ------------------------------------------------------------------
    # End-to-end integration: full run_pipeline() verification
    # ------------------------------------------------------------------

    def test_pipeline_and_node_scope_chain_resolved_end_to_end(self, tmp_path: Path) -> None:
        """${pipeline.*} and cascaded ${nodes.*} all write expected values to the store.

        Exercises AC-001, AC-002, AC-005 across a three-node chain in a
        single run_pipeline() call, verifying that every resolved value
        appears in run_variables.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "node_a": {
                        "type": "script",
                        "script": "echo a",
                        "input": {"config": "${pipeline.env}"},
                        "outputs": {"value": "stdout"},
                    },
                    "node_b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {
                            "config": "${pipeline.env}",
                            "a_result": "${nodes.node_a.value}",
                        },
                        "outputs": {"value": "stdout"},
                    },
                    "node_c": {
                        "type": "script",
                        "script": "echo c",
                        "input": {"b_result": "${nodes.node_b.value}"},
                    },
                },
                variables={"env": "staging"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "e2e-chain")

        node_outputs: dict[str, str] = {
            "node_a": "out-a",
            "node_b": "out-b",
            "node_c": "out-c",
        }

        def fake_execute(
            node: object,
            config: object,
            workspace_root: object,
            model_mapping: object,
            pipeline_id: object,
            predecessor_session_id: object = None,
            branch_keys: object = None,
            **kwargs: object,
        ) -> tuple[str, None]:
            value = node_outputs[node.id]  # type: ignore[attr-defined]
            if node.output_schema:  # type: ignore[attr-defined]
                return json.dumps({"value": value}), None
            return value, None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("e2e-chain", pipeline_path, tmp_path, store)

        variables = _query_run_variables(tmp_path / "state.db", "e2e-chain")
        assert variables["nodes.node_a.input.config"] == "staging"
        assert variables["nodes.node_b.input.config"] == "staging"
        assert variables["nodes.node_b.input.a_result"] == "out-a"
        assert variables["nodes.node_c.input.b_result"] == "out-b"
        assert store.get_pipeline("e2e-chain")["status"] == "complete"

    def test_additional_context_expression_resolved_before_dispatch(self, tmp_path: Path) -> None:
        """${pipeline.*} in additional_context is replaced before execute_node is called.

        Verifies AC-007: expressions inside additional_context are resolved at
        runtime so the executor receives the interpolated string, not the
        raw template.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": "echo ok",
                        "outputs": {"output": "stdout"},
                    },
                    "router": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "Route ${pipeline.environment} traffic: approve or reject.",
                        "input": {"upstream_output": "${nodes.entry.output}"},
                    },
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"upstream_output": "${nodes.router.approve}"},
                    },
                    "skip": {
                        "type": "script",
                        "script": "echo skip",
                        "input": {"upstream_output": "${nodes.router.reject}"},
                    },
                },
                variables={"environment": "production"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "e2e-ctx")

        dispatched_contexts: list[str] = []

        def fake_execute(
            node: object,
            config: object,
            workspace_root: object,
            model_mapping: object,
            pipeline_id: object,
            predecessor_session_id: object = None,
            branch_keys: object = None,
            **kwargs: object,
        ) -> tuple[str, None]:
            if getattr(node, "additional_context", None):
                dispatched_contexts.append(node.additional_context)  # type: ignore[attr-defined]
            if node.output_schema:  # type: ignore[attr-defined]
                return json.dumps({"output": "ok"}), None
            return "approve", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("e2e-ctx", pipeline_path, tmp_path, store)

        assert dispatched_contexts, "logic node additional_context was never dispatched"
        resolved = dispatched_contexts[0]
        assert "production" in resolved, f"expected 'production' in: {resolved!r}"
        assert "${" not in resolved, f"unresolved expressions remain: {resolved!r}"

    def test_additional_context_resolves_upstream_node_output(self, tmp_path: Path) -> None:
        """${nodes.<id>.output} in additional_context resolves to the upstream
        node's recorded output before dispatch.

        This is the mechanism the git-commit ``agent_plan`` node relies on: a
        ``fresh`` contract node whose predecessor is a script node receives that
        node's output ONLY when it is injected through ``additional_context`` (a
        real AI tool never sees ``upstream_output``, and there is no shared
        session to resume). The upstream script's stdout must be resolved and
        reach the executor's prompt context, else the node runs blind. Resolution
        happens at the engine dispatch layer (identical for agent and logic
        nodes); the git-commit source-config guard pins the real agent node.
        """
        staged_json = (
            '{"files": ["src/foo.py"], "user_message": "", "diff": "diff --git a/src/foo.py"}'
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "stage": {
                        "type": "script",
                        "script": "echo staged",
                        "outputs": {"raw": "stdout"},
                    },
                    "planner": {
                        "type": "agent_router",
                        "contract": "test-plan",
                        "additional_context": "Analyze this input:\n${nodes.stage.raw}",
                        "input": {"upstream_output": "${nodes.stage.raw}"},
                    },
                    "done": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"upstream_output": "${nodes.planner.approve}"},
                    },
                    "skip": {
                        "type": "script",
                        "script": "echo skip",
                        "input": {"upstream_output": "${nodes.planner.reject}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "ctx-node-ref")

        captured: dict[str, str] = {}

        def fake_execute(
            node: object,
            config: object,
            workspace_root: object,
            model_mapping: object,
            pipeline_id: object,
            predecessor_session_id: object = None,
            branch_keys: object = None,
            **kwargs: object,
        ) -> tuple[str, None]:
            node_id = getattr(node, "id", None)
            if node_id == "stage":
                return json.dumps({"raw": staged_json}), None
            if node_id == "planner":
                captured["additional_context"] = getattr(node, "additional_context", "") or ""
                return "approve", None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("ctx-node-ref", pipeline_path, tmp_path, store)

        resolved = captured.get("additional_context", "")
        assert staged_json in resolved, (
            "additional_context must contain the resolved upstream (stage) node "
            f"output; got: {resolved!r}"
        )
        assert "${" not in resolved, f"unresolved expressions remain: {resolved!r}"

    def test_development_demo_declares_variables_block(self) -> None:
        """Regression guard: development.yaml variables block is present and parseable."""
        config = load_pipeline_config(_DEMO_PIPELINES / "development.yaml")
        assert "environment" in config.variables


# ---------------------------------------------------------------------------
# REQ-PIPELINE-020: Script outputs block — parse and validation
# ---------------------------------------------------------------------------


class TestScriptOutputsParsing:
    """Parse-time structural checks for the 'outputs' block (AC-001, AC-006)."""

    def test_valid_return_code_outputs_block_parses(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "classify": {
                        "type": "script",
                        "script": "classify.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"success": "ok_branch", "failure": "err_branch"},
                        },
                    },
                    "ok_consumer": {
                        "type": "script",
                        "script": "ok.sh",
                        "input": {"data": "${nodes.classify.ok_branch}"},
                    },
                    "err_consumer": {
                        "type": "script",
                        "script": "err.sh",
                        "input": {"data": "${nodes.classify.err_branch}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        classify = next(n for n in config.nodes if n.id == "classify")
        assert classify.outputs_config is not None
        assert classify.outputs_config.mode == "return_code"
        assert classify.outputs_config.map == {"success": "ok_branch", "failure": "err_branch"}

    def test_valid_stdout_outputs_block_parses(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "detect": {
                        "type": "script",
                        "script": "detect.sh",
                        "outputs": {
                            "mode": "stdout",
                            "map": {"PASS": "passed", "FAIL": "failed"},
                            "default": "unknown_branch",
                        },
                    },
                    "passed_consumer": {
                        "type": "script",
                        "script": "ok.sh",
                        "input": {"data": "${nodes.detect.passed}"},
                    },
                    "failed_consumer": {
                        "type": "script",
                        "script": "err.sh",
                        "input": {"data": "${nodes.detect.failed}"},
                    },
                    "unknown_consumer": {
                        "type": "script",
                        "script": "unk.sh",
                        "input": {"data": "${nodes.detect.unknown_branch}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        detect = next(n for n in config.nodes if n.id == "detect")
        assert detect.outputs_config is not None
        assert detect.outputs_config.mode == "stdout"
        assert detect.outputs_config.default == "unknown_branch"

    def test_valid_output_file_outputs_block_parses(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "grade": {
                        "type": "script",
                        "script": "grade.sh",
                        "outputs": {
                            "mode": "output_file",
                            "expression": "$.grade",
                            "map": {"A": "high_branch", "B": "mid_branch"},
                        },
                    },
                    "high_consumer": {
                        "type": "script",
                        "script": "high.sh",
                        "input": {"data": "${nodes.grade.high_branch}"},
                    },
                    "mid_consumer": {
                        "type": "script",
                        "script": "mid.sh",
                        "input": {"data": "${nodes.grade.mid_branch}"},
                    },
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        grade = next(n for n in config.nodes if n.id == "grade")
        assert grade.outputs_config is not None
        assert grade.outputs_config.expression == "$.grade"

    def test_invalid_mode_rejected_at_parse(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {"mode": "magic", "map": {"ok": "branch"}},
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "mode" in str(exc_info.value)

    def test_non_mapping_outputs_value_rejected_at_parse(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": "return_code",
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError):
            load_pipeline_config(pipeline_path)

    def test_node_without_outputs_has_none_config(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"s": {"type": "script", "script": "s.sh"}}),
        )

        config = load_pipeline_config(pipeline_path)

        s = next(n for n in config.nodes if n.id == "s")
        assert s.outputs_config is None
        assert s.output_schema == {}


class TestScriptTypedOutputsParsing:
    """Typed output schema on script nodes (REQ-PIPELINE-032 AC-002)."""

    def test_typed_outputs_block_parses_into_output_schema(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "result": {"type": "string"},
                            "score": {"type": "number", "required": False},
                            "decision": {
                                "type": "enum",
                                "values": ["approve", "reject"],
                            },
                        },
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        s = next(n for n in config.nodes if n.id == "s")
        # The typed schema lands on output_schema, not the routing config.
        assert s.outputs_config is None
        assert s.output_schema["result"].type == "string"
        assert s.output_schema["result"].required is True
        assert s.output_schema["score"].required is False
        assert s.output_schema["decision"].values == ("approve", "reject")

    def test_routing_block_does_not_populate_output_schema(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"0": "ok"},
                            "default": "fail",
                        },
                    }
                }
            ),
        )

        config = load_pipeline_config(pipeline_path)

        s = next(n for n in config.nodes if n.id == "s")
        assert s.outputs_config is not None
        assert s.output_schema == {}

    def test_invalid_typed_outputs_rejected_at_parse(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {"d": {"type": "enum"}},
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError):
            load_pipeline_config(pipeline_path)


class TestTypedOutputValidationOnExit:
    """Engine-side validation of captured outputs on node exit (AC-003/004/005)."""

    def _typed_script_pipeline(self) -> dict:
        return _minimal_pipeline(
            {
                "produce": {
                    "type": "script",
                    "script": "echo payload",
                    "outputs": {
                        "result": {"type": "string"},
                        "score": {"type": "number", "required": False},
                        "decision": {
                            "type": "enum",
                            "values": ["approve", "reject"],
                        },
                    },
                }
            }
        )

    def test_valid_outputs_accepted_and_stored(self, tmp_path: Path):
        pipeline_path = _write_pipeline(tmp_path, self._typed_script_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-typed-ok")
        payload = json.dumps({"result": "done", "score": 7, "decision": "approve"})

        with patch(
            "artalized_pipeline.engine.execute_node", side_effect=lambda *a, **k: (payload, None)
        ):
            run_pipeline("pipe-typed-ok", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-typed-ok")["status"] == "complete"
        assert store.get_variable("pipe-typed-ok", "nodes.produce.output", "result") == "done"
        assert store.get_variable("pipe-typed-ok", "nodes.produce.output", "score") == "7"
        assert store.get_variable("pipe-typed-ok", "nodes.produce.output", "decision") == "approve"

    def test_missing_required_output_fails_node(self, tmp_path: Path):
        pipeline_path = _write_pipeline(tmp_path, self._typed_script_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-typed-missing")
        payload = json.dumps({"decision": "approve"})  # 'result' missing

        with patch(
            "artalized_pipeline.engine.execute_node", side_effect=lambda *a, **k: (payload, None)
        ):
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline("pipe-typed-missing", pipeline_path, tmp_path, store)

        assert exc.value.code == OUTPUT_VALIDATION_FAILED
        assert exc.value.key == "result"
        assert store.get_pipeline("pipe-typed-missing")["status"] == "failed"

    def test_missing_required_output_persists_produced_output_on_node_run(self, tmp_path: Path):
        """REQ-UI-058 bug-013: schema validation failing after the node
        already produced output must not discard that output -- the
        node_runs row should carry it alongside the validation
        failure_reason so the monitor pane shows what the node actually
        returned instead of nothing."""
        pipeline_path = _write_pipeline(tmp_path, self._typed_script_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-typed-missing-output")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("pipe-typed-missing-output", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-typed-missing-output",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-typed-missing",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        payload = json.dumps({"decision": "approve"})  # 'result' missing

        with patch(
            "artalized_pipeline.engine.execute_node", side_effect=lambda *a, **k: (payload, None)
        ):
            with pytest.raises(OutputValidationError):
                run_pipeline(
                    "pipe-typed-missing-output",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )

        node_runs = identity_store.list_node_runs(run["id"])
        assert len(node_runs) == 1
        node_run = node_runs[0]
        assert node_run["status"] == "failed"
        assert node_run["output"] == payload
        detail = json.loads(node_run["output_detail"])
        assert detail["kind"] == "script"

    def test_wrong_type_output_fails_node(self, tmp_path: Path):
        pipeline_path = _write_pipeline(tmp_path, self._typed_script_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-typed-wrongtype")
        payload = json.dumps({"result": "done", "score": "high", "decision": "approve"})

        with patch(
            "artalized_pipeline.engine.execute_node", side_effect=lambda *a, **k: (payload, None)
        ):
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline("pipe-typed-wrongtype", pipeline_path, tmp_path, store)

        assert exc.value.key == "score"
        assert exc.value.expected_type == "number"

    def test_unknown_output_key_fails_node(self, tmp_path: Path):
        pipeline_path = _write_pipeline(tmp_path, self._typed_script_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-typed-unknown")
        payload = json.dumps({"result": "done", "decision": "approve", "rogue": 1})

        with patch(
            "artalized_pipeline.engine.execute_node", side_effect=lambda *a, **k: (payload, None)
        ):
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline("pipe-typed-unknown", pipeline_path, tmp_path, store)

        assert exc.value.key == "rogue"

    def test_non_json_payload_fails_node(self, tmp_path: Path):
        pipeline_path = _write_pipeline(tmp_path, self._typed_script_pipeline())
        store = _make_store(tmp_path)
        _register(store, "pipe-typed-nonjson")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: ("not json at all", None),
        ):
            with pytest.raises(OutputValidationError):
                run_pipeline("pipe-typed-nonjson", pipeline_path, tmp_path, store)

    def test_node_without_typed_outputs_is_noop(self, tmp_path: Path):
        # A script with no typed outputs keeps the single implicit channel.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"s": {"type": "script", "script": "echo hi"}}),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-untyped")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: ("free text blob", None),
        ):
            run_pipeline("pipe-untyped", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-untyped")["status"] == "complete"
        assert store.get_node_output("pipe-untyped", "s") == "free text blob"

    def test_downstream_resolves_typed_output_per_key(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo payload",
                        "outputs": {"result": {"type": "string"}},
                    },
                    "consume": {
                        "type": "script",
                        "script": "echo consume",
                        "input": {"data": "${nodes.produce.result}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-typed-ref")

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.id == "produce":
                return json.dumps({"result": "the-value"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-typed-ref", pipeline_path, tmp_path, store)

        # The consume node's input map resolved ${nodes.produce.result} from the
        # per-key variable store, not the raw output blob.
        assert store.get_variable("pipe-typed-ref", "nodes.consume.input", "data") == "the-value"


def _seed_agent_output_via_store(
    store: "SQLiteStateStore", run_id: str, node_id: str, payload: dict
) -> None:
    """Simulate the MCP's `write_output` calls for an agent node under test.

    Writes each key in *payload* into the run-scoped variable store under
    ``nodes.<node_id>.output`` the way the real MCP does (REQ-PIPELINE-033
    AC-004), so the engine's `_collect_mcp_written_outputs` sees them at node
    exit instead of parsing a stdout blob (the pre-REQ-PIPELINE-033 stopgap,
    still used for script nodes only).
    """
    for key, value in payload.items():
        if isinstance(value, bool):
            value_type = "boolean"
        elif isinstance(value, (int, float)):
            value_type = "number"
        elif isinstance(value, dict):
            value_type = "object"
        elif isinstance(value, list):
            value_type = "list"
        else:
            value_type = "string"
        encoded = value if isinstance(value, str) else json.dumps(value)
        store.set_variable(run_id, f"nodes.{node_id}.output", key, encoded, value_type)


class TestAgentJsonStringOutputCoercion:
    """REQ-PIPELINE-075: JSON-string agent outputs are coerced at node exit."""

    def _setup(self, tmp_path: Path) -> Path:
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "review.json").write_text(
            json.dumps(
                {
                    "name": "review",
                    "input": "text",
                    "output": {
                        "tags": {
                            "type": "list",
                            "required": False,
                            "items": {"type": "string"},
                        },
                        "meta": {"type": "object", "required": False},
                        "score": {"type": "number", "required": False},
                        "ok": {"type": "boolean", "required": False},
                        "note": {"type": "string", "required": False},
                    },
                }
            )
        )
        (tmp_path / ".artalized" / "nodes" / "review").mkdir(parents=True, exist_ok=True)
        _write_default_binding(tmp_path, {"review": "review"})
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "review",
                        "input": {"text": "seed"},
                    }
                }
            ),
        )

    def _run(self, tmp_path: Path, pipeline_id: str, raw: dict):
        pipeline_path = self._setup(tmp_path)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id_,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            run_id = kwargs.get("run_id") or pipeline_id_
            for key, value in raw.items():
                store.set_variable(run_id, f"nodes.{node.id}.output", key, value, "string")
            return "", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
        return store

    def test_json_strings_coerced_and_stored_with_native_labels(self, tmp_path: Path):
        native = {
            "tags": ["a", "b"],
            "meta": {"k": 1},
            "score": 4,
            "ok": True,
        }
        store = self._run(
            tmp_path,
            "pipe-coerce-ok",
            {key: json.dumps(value) for key, value in native.items()},
        )
        assert store.get_pipeline("pipe-coerce-ok")["status"] == "complete"
        for key, value in native.items():
            assert store.get_variable("pipe-coerce-ok", "nodes.analyse.output", key) == json.dumps(
                value
            )
            assert (
                store.get_variable_type("pipe-coerce-ok", "nodes.analyse.output", key)
                == {"tags": "list", "meta": "object", "score": "number", "ok": "boolean"}[key]
            )

    def test_string_declared_output_stays_literal(self, tmp_path: Path):
        store = self._run(tmp_path, "pipe-coerce-str", {"note": "[1, 2]"})
        assert store.get_variable("pipe-coerce-str", "nodes.analyse.output", "note") == "[1, 2]"
        assert (
            store.get_variable_type("pipe-coerce-str", "nodes.analyse.output", "note") == "string"
        )

    @pytest.mark.parametrize(
        "key,raw,expected_type",
        [
            ("tags", "not json", "list"),
            ("tags", '{"a": 1}', "list"),
            ("tags", "[1, 2]", "list"),
            ("score", '"high"', "number"),
        ],
    )
    def test_invalid_values_fail_with_original_observed_value(
        self, tmp_path: Path, key, raw, expected_type
    ):
        with pytest.raises(OutputValidationError) as exc:
            self._run(tmp_path, "pipe-coerce-bad", {key: raw})
        assert exc.value.code == OUTPUT_VALIDATION_FAILED
        assert exc.value.key == key
        assert exc.value.expected_type == expected_type
        assert exc.value.observed_value == raw


class TestAgentTypedOutputValidationOnExit:
    """Engine-side validation of an AGENT node's captured outputs on node exit.

    Exercises the AC-001a path: the agent's effective output schema is resolved
    from the binding-resolved contract file (``.artalized/contracts/<name>.json``)
    via ``binding.load_contract``, not from a node-directory ``contract.json``.
    The agent's captured outputs are collected from the run-scoped variable
    store (REQ-PIPELINE-033 AC-004: populated by the MCP's ``write_output``
    calls during the invocation), not by parsing the returned output blob.
    """

    def _setup_agent_pipeline(self, tmp_path: Path) -> Path:
        """Write a single-agent pipeline plus its binding-resolved contract.

        The contract declares a typed ``output`` block keyed by ``review``
        (required string), ``score`` (optional number), and ``decision``
        (enum). The binding maps ``review -> review`` (skill same as contract)
        under ``ai_tool: claude``; the workflow directory is created so startup
        validation passes.
        """
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "review.json").write_text(
            json.dumps(
                {
                    "name": "review",
                    "input": "text",
                    "output": {
                        "review": {"type": "string"},
                        "score": {"type": "number", "required": False},
                        "decision": {
                            "type": "enum",
                            "values": ["approve", "reject"],
                        },
                    },
                }
            )
        )
        # Satisfy the workflow-directory existence check for the resolved skill.
        (tmp_path / ".artalized" / "nodes" / "review").mkdir(parents=True, exist_ok=True)
        _write_default_binding(tmp_path, {"review": "review"})
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "review",
                        # REQ-PIPELINE-070: the contract declares input
                        # 'text', so the node's input map must supply it.
                        "input": {"text": "seed"},
                    }
                }
            ),
        )

    def test_valid_agent_outputs_accepted_and_stored(self, tmp_path: Path):
        pipeline_path = self._setup_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-agent-ok")
        payload = {"review": "looks good", "score": 9, "decision": "approve"}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            _seed_agent_output_via_store(
                store, kwargs.get("run_id") or pipeline_id, node.id, payload
            )
            return "", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-agent-ok", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-agent-ok")["status"] == "complete"
        assert store.get_variable("pipe-agent-ok", "nodes.analyse.output", "review") == "looks good"
        assert store.get_variable("pipe-agent-ok", "nodes.analyse.output", "score") == "9"
        assert store.get_variable("pipe-agent-ok", "nodes.analyse.output", "decision") == "approve"

    def test_missing_required_agent_output_fails_node(self, tmp_path: Path):
        pipeline_path = self._setup_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-agent-missing")
        payload = {"decision": "approve"}  # 'review' missing

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            _seed_agent_output_via_store(
                store, kwargs.get("run_id") or pipeline_id, node.id, payload
            )
            return "", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline("pipe-agent-missing", pipeline_path, tmp_path, store)

        assert exc.value.code == OUTPUT_VALIDATION_FAILED
        assert exc.value.key == "review"
        assert store.get_pipeline("pipe-agent-missing")["status"] == "failed"

    def test_wrong_type_agent_output_fails_node(self, tmp_path: Path):
        pipeline_path = self._setup_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-agent-wrongtype")
        payload = {"review": "ok", "score": "high", "decision": "approve"}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            _seed_agent_output_via_store(
                store, kwargs.get("run_id") or pipeline_id, node.id, payload
            )
            return "", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline("pipe-agent-wrongtype", pipeline_path, tmp_path, store)

        assert exc.value.key == "score"
        assert exc.value.expected_type == "number"

    def test_out_of_range_enum_agent_output_fails_node(self, tmp_path: Path):
        pipeline_path = self._setup_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-agent-enum")
        payload = {"review": "ok", "decision": "maybe"}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            _seed_agent_output_via_store(
                store, kwargs.get("run_id") or pipeline_id, node.id, payload
            )
            return "", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline("pipe-agent-enum", pipeline_path, tmp_path, store)

        assert exc.value.key == "decision"

    def test_unknown_agent_output_key_fails_node(self, tmp_path: Path):
        pipeline_path = self._setup_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-agent-unknown")
        payload = {"review": "ok", "decision": "approve", "rogue": 1}

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            _seed_agent_output_via_store(
                store, kwargs.get("run_id") or pipeline_id, node.id, payload
            )
            return "", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline("pipe-agent-unknown", pipeline_path, tmp_path, store)

        assert exc.value.key == "rogue"

    def test_agent_without_typed_outputs_is_noop(self, tmp_path: Path):
        # An agent whose binding-resolved contract declares no 'output' block
        # keeps the single implicit output channel — no JSON parsing imposed.
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "review.json").write_text(json.dumps({"name": "review", "input": "text"}))
        (tmp_path / ".artalized" / "nodes" / "review").mkdir(parents=True, exist_ok=True)
        _write_default_binding(tmp_path, {"review": "review"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "review",
                        # REQ-PIPELINE-070: the contract declares input
                        # 'text', so the node's input map must supply it.
                        "input": {"text": "seed"},
                    }
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-agent-untyped")

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: ("free text review", None),
        ):
            run_pipeline("pipe-agent-untyped", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-agent-untyped")["status"] == "complete"
        assert store.get_node_output("pipe-agent-untyped", "analyse") == "free text review"

    def test_mcp_restart_mid_node_does_not_lose_prior_writes(self, tmp_path: Path):
        """REQ-PIPELINE-033 AC-007: a simulated MCP crash/respawn mid-node must
        not lose outputs written before the restart -- every write_output call
        lands in run_variables keyed by (run_id, scope, key), independent of
        which MCP process instance performed it."""
        pipeline_path = self._setup_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-agent-restart")

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            run_id = kwargs.get("run_id") or pipeline_id
            # Simulate a write_output call from a first MCP process instance...
            _seed_agent_output_via_store(store, run_id, node.id, {"review": "looks good"})
            # ...the MCP process is killed and respawned (a fresh instance,
            # same run_id/node_id identity)...
            # ...then a second write_output call from the new instance.
            _seed_agent_output_via_store(
                store, run_id, node.id, {"score": 9, "decision": "approve"}
            )
            return "", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-agent-restart", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-agent-restart")["status"] == "complete"
        assert (
            store.get_variable("pipe-agent-restart", "nodes.analyse.output", "review")
            == "looks good"
        )
        assert store.get_variable("pipe-agent-restart", "nodes.analyse.output", "score") == "9"


class TestVariableSizeErrorPropagation:
    """REQ-PIPELINE-033 bug-014: AC-010's 1MB ``run_variables`` per-value cap
    (``VariableSizeError``, ``state.py::set_variable``) must not propagate
    uncaught out of ``run_pipeline``. Both ``state.set_variable`` call sites
    in ``engine.py`` -- the resolved-``input_map`` write (before node
    execution) and the validated-output write (``_validate_and_store_outputs``,
    after node execution) -- route an oversize value through the same
    terminal-failure sequence (``record_node_failure`` /
    ``update_status(failed)`` / ``transition_node_run(FAILED, ...)``) used by
    every other failure mode, instead of crashing the engine process.
    """

    def test_oversize_script_output_fails_node_cleanly(self, tmp_path: Path):
        """A script node's declared output is never size-checked anywhere
        else first (unlike an agent's ``write_output`` calls, capped at
        write time) -- ``_validate_and_store_outputs``'s own
        ``set_variable`` call (engine.py:2813) is where an oversize value
        first surfaces."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo payload",
                        "outputs": {"big": {"type": "string"}},
                    }
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-oversize-output")
        oversize_value = "x" * (1_048_576 + 1)

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: (json.dumps({"big": oversize_value}), None),
        ):
            with pytest.raises(VariableSizeError) as exc:
                run_pipeline("pipe-oversize-output", pipeline_path, tmp_path, store)

        assert exc.value.envelope()["code"] == "variable_value_too_large"
        assert store.get_pipeline("pipe-oversize-output")["status"] == "failed"

    def test_oversize_resolved_input_fails_node_cleanly(self, tmp_path: Path):
        """A large resolved value flowing into a node's ``input_map`` is
        written to the variable store BEFORE the node executes (engine.py's
        inline write, no prior cap applies) -- an oversize value must fail the
        node cleanly instead of raising uncaught out of ``run_pipeline``.

        Sources the oversize value from a ``${pipeline.*}`` variable override
        (REQ-PIPELINE-035 ``initial_inputs``) rather than an upstream node's
        typed ``outputs:`` (REQ-PIPELINE-034 AC-010 requires a producer node
        to declare a schema key to be referenceable at all, and that
        producer's own typed-output store write would hit the very same
        size cap first -- shadowing the specific write path this test
        targets: the CONSUMING node's own input_map resolution).
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"big": "${pipeline.big}"},
                    },
                },
                variables={"big": "small"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-oversize-input")
        oversize_value = "x" * (1_048_576 + 1)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(VariableSizeError) as exc:
                run_pipeline(
                    "pipe-oversize-input",
                    pipeline_path,
                    tmp_path,
                    store,
                    initial_inputs={"big": oversize_value},
                )

        assert exc.value.envelope()["code"] == "variable_value_too_large"
        assert store.get_pipeline("pipe-oversize-input")["status"] == "failed"


class TestInterpolatedInputTooLargePropagation:
    """REQ-PIPELINE-065 AC-006: an oversized interpolated input must fail the
    node cleanly (terminal failure, structured envelope) rather than raise
    uncaught out of ``run_pipeline`` or silently truncate the prompt. Mirrors
    ``TestVariableSizeErrorPropagation``'s bug-014 pattern for the analogous
    interpolation-budget guard."""

    def test_oversize_interpolated_input_fails_node_cleanly(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "agent",
                        "prompt": "summarize",
                        "interpolate_inputs": True,
                        "input": {"big": "${nodes.a.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-oversize-interpolated")
        oversize_value = "x" * (400_000 + 1)

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.id == "a":
                # 'a' declares its 'output' channel (REQ-PIPELINE-034 AC-010),
                # so its captured payload is the declared-output envelope.
                return json.dumps({"output": oversize_value}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            with pytest.raises(InterpolatedInputTooLargeError) as exc:
                run_pipeline("pipe-oversize-interpolated", pipeline_path, tmp_path, store)

        assert exc.value.envelope()["code"] == "interpolated_input_too_large"
        assert store.get_pipeline("pipe-oversize-interpolated")["status"] == "failed"

    def test_within_budget_interpolated_input_does_not_fail_node(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "agent",
                        "prompt": "summarize",
                        "interpolate_inputs": True,
                        "input": {"small": "${nodes.a.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-within-budget-interpolated")

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            **kwargs,
        ):
            if node.id == "a":
                return json.dumps({"output": "a small value"}), None
            return "ok", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-within-budget-interpolated", pipeline_path, tmp_path, store)

        assert store.get_pipeline("pipe-within-budget-interpolated")["status"] == "complete"


class TestAgentOutputRetryLoop:
    """REQ-PIPELINE-033 AC-008/AC-009: bounded retry loop for schema-invalid
    agent output, driven through the real runner dispatch via the `scripted`
    ai_tool (not a direct `execute_node` stub) so the retry's re-invocation
    through `execute_agent_node` is exercised for real, not just simulated."""

    def _setup_scripted_agent_pipeline(self, tmp_path: Path) -> Path:
        """Write the pipeline + contract + binding under a fresh `tmp_path`.

        Deliberately does NOT pass a `pipeline_id` to `_write_default_binding`
        -- binding resolution is keyed by the pipeline YAML's own declared
        `pipeline.id` (defaulted to "test-pipeline" by `_minimal_pipeline`),
        which is a distinct concept from the *runtime* `pipeline_id` argument
        passed to `run_pipeline()` for state-store scoping. Passing the
        runtime id here would write a binding file `run_pipeline` never looks
        up, silently falling back to the default `ai_tool` (a real `claude`
        invocation) instead of `scripted` -- exactly the bug this docstring
        exists to prevent regressing.
        """
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "review.json").write_text(
            json.dumps(
                {
                    "name": "review",
                    "input": "text",
                    "output": {
                        "review": {"type": "string"},
                        "decision": {
                            "type": "enum",
                            "values": ["approve", "reject"],
                        },
                    },
                }
            )
        )
        (tmp_path / ".artalized" / "nodes" / "review").mkdir(parents=True, exist_ok=True)
        _write_default_binding(tmp_path, {"review": "review"}, ai_tool="scripted")
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "review",
                        # REQ-PIPELINE-070: the contract declares input
                        # 'text', so the node's input map must supply it.
                        "input": {"text": "seed"},
                    }
                }
            ),
        )

    def test_recovers_on_second_attempt(self, tmp_path: Path):
        """(a) First output schema-invalid, second conforms -> node completes,
        corrected value persisted, exactly one retry."""
        pipeline_id = "pipe-retry-recover"
        pipeline_path = self._setup_scripted_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(
            agent_outputs={
                "analyse": [
                    json.dumps({"decision": "approve"}),  # missing 'review' -> invalid
                    json.dumps({"review": "looks good", "decision": "approve"}),  # valid
                ]
            }
        )
        register_scripted_fixture(pipeline_id, fixture)
        try:
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id="run-retry-recover",
                hitl_db_path=tmp_path / "state.db",
            )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert store.get_pipeline(pipeline_id)["status"] == "complete"
        assert (
            store.get_variable("run-retry-recover", "nodes.analyse.output", "review")
            == "looks good"
        )
        assert fixture.agent_invocation_count("analyse") == 2

    def test_partial_rewrite_preserves_prior_valid_key(self, tmp_path: Path):
        """bug-011: an agent that reasonably rewrites ONLY the corrected key
        on attempt 2 must still succeed -- a prior attempt's already-valid
        declared key must survive the retry, not be wiped and then reported
        as a spurious "missing" failure."""
        pipeline_id = "pipe-retry-partial"
        pipeline_path = self._setup_scripted_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(
            agent_outputs={
                "analyse": [
                    # 'review' is valid; 'decision' is an invalid enum value.
                    json.dumps({"review": "solid analysis", "decision": "maybe"}),
                    # Attempt 2 rewrites ONLY the offending key, per AC-008's
                    # documented UPSERT contract -- 'review' is not resent.
                    json.dumps({"decision": "approve"}),
                ]
            }
        )
        register_scripted_fixture(pipeline_id, fixture)
        try:
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id="run-retry-partial",
                hitl_db_path=tmp_path / "state.db",
            )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert store.get_pipeline(pipeline_id)["status"] == "complete"
        # The never-rewritten key survived the retry's targeted clear.
        assert (
            store.get_variable("run-retry-partial", "nodes.analyse.output", "review")
            == "solid analysis"
        )
        # The corrected key was upserted in place.
        assert (
            store.get_variable("run-retry-partial", "nodes.analyse.output", "decision") == "approve"
        )
        assert fixture.agent_invocation_count("analyse") == 2

    def test_retry_clears_undeclared_key_from_prior_attempt(self, tmp_path: Path):
        """A schema-undeclared key written on a rejected attempt must not
        survive into the next attempt's validation -- only declared keys are
        preserved by the targeted clear (bug-011)."""
        pipeline_id = "pipe-retry-undeclared"
        pipeline_path = self._setup_scripted_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(
            agent_outputs={
                "analyse": [
                    # 'extra' is not declared by the 'review' contract.
                    json.dumps({"review": "ok", "decision": "approve", "extra": "stray"}),
                    # Attempt 2 conforms and does not repeat 'extra'.
                    json.dumps({"review": "ok", "decision": "approve"}),
                ]
            }
        )
        register_scripted_fixture(pipeline_id, fixture)
        try:
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id="run-retry-undeclared",
                hitl_db_path=tmp_path / "state.db",
            )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert store.get_pipeline(pipeline_id)["status"] == "complete"
        # The undeclared key from the rejected attempt must not linger.
        assert store.get_variable("run-retry-undeclared", "nodes.analyse.output", "extra") is None
        assert fixture.agent_invocation_count("analyse") == 2

    def test_exhausts_budget_and_fails(self, tmp_path: Path):
        """(b) An agent that never conforms fails after exactly the
        configured retry budget (default 2 -> 3 total invocations) with the
        REQ-PIPELINE-032 structured error."""
        pipeline_id = "pipe-retry-exhaust"
        pipeline_path = self._setup_scripted_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        never_conforms = [json.dumps({"decision": "approve"})] * 10  # 'review' always missing
        fixture = ScriptedFixture(agent_outputs={"analyse": never_conforms})
        register_scripted_fixture(pipeline_id, fixture)
        try:
            with pytest.raises(OutputValidationError) as exc:
                run_pipeline(
                    pipeline_id,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id="run-retry-exhaust",
                    hitl_db_path=tmp_path / "state.db",
                )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert exc.value.code == OUTPUT_VALIDATION_FAILED
        assert exc.value.key == "review"
        assert store.get_pipeline(pipeline_id)["status"] == "failed"
        assert fixture.agent_invocation_count("analyse") == 3

    def test_first_attempt_valid_triggers_zero_retries(self, tmp_path: Path):
        """(c) A first-attempt-valid output triggers zero retries."""
        pipeline_id = "pipe-retry-zero"
        pipeline_path = self._setup_scripted_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(
            agent_outputs={"analyse": json.dumps({"review": "ok", "decision": "approve"})}
        )
        register_scripted_fixture(pipeline_id, fixture)
        try:
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id="run-retry-zero",
                hitl_db_path=tmp_path / "state.db",
            )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert store.get_pipeline(pipeline_id)["status"] == "complete"
        assert fixture.agent_invocation_count("analyse") == 1

    def test_non_agent_node_type_is_never_retried(self, tmp_path: Path):
        """Regression: a `script` node's schema-invalid output fails on the
        first attempt -- the retry loop's `retry_budget` is 0 for every
        node type except `agent`, so `execute_node` is called exactly once."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo payload",
                        "outputs": {"result": {"type": "string"}},
                    }
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-script-no-retry")
        invalid_payload = json.dumps({"wrong_key": "x"})
        mock_execute = MagicMock(return_value=(invalid_payload, None))

        with patch("artalized_pipeline.engine.execute_node", mock_execute):
            with pytest.raises(OutputValidationError):
                run_pipeline("pipe-script-no-retry", pipeline_path, tmp_path, store)

        assert mock_execute.call_count == 1

    def test_retry_budget_env_var_overrides_attempt_count(self, tmp_path: Path, monkeypatch):
        """The retry budget is configurable via ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET."""
        monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "0")
        pipeline_id = "pipe-retry-budget-zero"
        pipeline_path = self._setup_scripted_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(agent_outputs={"analyse": [json.dumps({"decision": "approve"})]})
        register_scripted_fixture(pipeline_id, fixture)
        try:
            with pytest.raises(OutputValidationError):
                run_pipeline(
                    pipeline_id,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id="run-retry-budget-zero",
                    hitl_db_path=tmp_path / "state.db",
                )
        finally:
            clear_scripted_fixture(pipeline_id)

        # Budget 0 -> exactly 1 attempt, no retries.
        assert fixture.agent_invocation_count("analyse") == 1


class TestPerNodeOutputRetryBudget:
    """REQ-EXTENSION-036 AC-003: an ``agent`` node may declare its own
    ``retry_budget:`` ceiling on output-schema re-prompts, overriding the
    engine-wide ``ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET`` default for that node
    only. Also AC-001/AC-004 at the engine level: an element-constrained list
    output rejects a prose element at the PRODUCING node, so no value reaches
    a downstream consumer.
    """

    PROSE = (
        "Given the constraints, the best identifier to use here would be "
        "REQ-ARCH-005 for this particular case."
    )

    def _setup(self, tmp_path: Path, retry_budget: int | None) -> Path:
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "select.json").write_text(
            json.dumps(
                {
                    "name": "select",
                    "input": "text",
                    "output": {
                        "IDENTIFIERS": {
                            "type": "list",
                            "items": {"type": "string", "pattern": r"^\S+$"},
                        }
                    },
                }
            )
        )
        (tmp_path / ".artalized" / "nodes" / "select").mkdir(parents=True, exist_ok=True)
        _write_default_binding(tmp_path, {"select": "select"}, ai_tool="scripted")
        node: dict = {
            "type": "agent",
            "contract": "select",
            "input": {"text": "seed"},
        }
        if retry_budget is not None:
            node["retry_budget"] = retry_budget
        return _write_pipeline(tmp_path, _minimal_pipeline({"analyse": node}))

    def test_self_corrects_within_the_per_node_budget(self, tmp_path: Path):
        """(a) Prose on attempt 1, a conforming identifier on attempt 2 ->
        the node completes, proving in-turn self-correction still works with
        the new element-level content checks in the loop."""
        pipeline_id = "pipe-items-retry-recover"
        pipeline_path = self._setup(tmp_path, retry_budget=1)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(
            agent_outputs={
                "analyse": [
                    json.dumps({"IDENTIFIERS": [self.PROSE]}),
                    json.dumps({"IDENTIFIERS": ["REQ-ARCH-005"]}),
                ]
            }
        )
        register_scripted_fixture(pipeline_id, fixture)
        try:
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id="run-items-recover",
                hitl_db_path=tmp_path / "state.db",
            )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert store.get_pipeline(pipeline_id)["status"] == "complete"
        assert fixture.agent_invocation_count("analyse") == 2

    def test_zero_budget_fails_on_the_first_non_conforming_attempt(
        self, tmp_path: Path, monkeypatch
    ):
        """(b) ``retry_budget: 0`` fails immediately with no re-invocation,
        even though the engine-wide default is deliberately set high here --
        proving the per-node override is read and honoured independently."""
        monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "5")
        pipeline_id = "pipe-items-retry-zero"
        pipeline_path = self._setup(tmp_path, retry_budget=0)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(
            agent_outputs={"analyse": [json.dumps({"IDENTIFIERS": [self.PROSE]})]}
        )
        register_scripted_fixture(pipeline_id, fixture)
        try:
            with pytest.raises(OutputValidationError) as exc_info:
                run_pipeline(
                    pipeline_id,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id="run-items-zero",
                    hitl_db_path=tmp_path / "state.db",
                )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert fixture.agent_invocation_count("analyse") == 1
        # AC-002/AC-004: the failure is raised at the producing node and the
        # envelope names the offending element, so the prose never reaches a
        # downstream consumer and the record is diagnosable on its own.
        envelope = exc_info.value.envelope()
        assert envelope["node_id"] == "analyse"
        assert envelope["key"] == "IDENTIFIERS"
        assert "list item 0" in envelope["expected_type"]
        assert envelope["observed_value"] == self.PROSE

    def test_omitted_budget_inherits_the_engine_wide_default(self, tmp_path: Path, monkeypatch):
        """A node omitting ``retry_budget:`` keeps today's behaviour."""
        monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "1")
        pipeline_id = "pipe-items-retry-default"
        pipeline_path = self._setup(tmp_path, retry_budget=None)
        store = _make_store(tmp_path)
        _register(store, pipeline_id)
        fixture = ScriptedFixture(
            agent_outputs={
                "analyse": [
                    json.dumps({"IDENTIFIERS": [self.PROSE]}),
                    json.dumps({"IDENTIFIERS": ["REQ-ARCH-005"]}),
                ]
            }
        )
        register_scripted_fixture(pipeline_id, fixture)
        try:
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id="run-items-default",
                hitl_db_path=tmp_path / "state.db",
            )
        finally:
            clear_scripted_fixture(pipeline_id)

        assert store.get_pipeline(pipeline_id)["status"] == "complete"
        assert fixture.agent_invocation_count("analyse") == 2

    @pytest.mark.parametrize(
        "value,message",
        [
            (-1, "between 0 and"),
            (11, "between 0 and"),
            ("two", "must be an integer"),
            (True, "must be an integer"),
        ],
    )
    def test_out_of_range_budget_is_rejected_at_parse_time(
        self, tmp_path: Path, value: object, message: str
    ):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "prompt": "do the thing",
                        "retry_budget": value,
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match=message):
            load_pipeline_config(pipeline_path)

    def test_budget_is_rejected_on_a_non_agent_node(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo payload",
                        "retry_budget": 1,
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="only accepted on 'agent' nodes"):
            load_pipeline_config(pipeline_path)


class TestContractAgentOutputReferenceValidation:
    """A contract-based agent's declared output keys live in its contract
    JSON, not on the parsed node -- the reference-existence check's elif
    chain must resolve them the same way ``_resolve_node_output_schema``
    does, alongside its existing script/gate ``outputs_config``, typed
    ``output_schema``, fan-out aggregation, and subpipeline branches.
    """

    def _write_agent_pipeline(self, tmp_path: Path, downstream_key: str) -> Path:
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "review.json").write_text(
            json.dumps(
                {
                    "name": "review",
                    "input": "text",
                    "output": {
                        "review": {"type": "string"},
                        "decision": {
                            "type": "enum",
                            "values": ["approve", "reject"],
                        },
                    },
                }
            )
        )
        (tmp_path / ".artalized" / "nodes" / "review").mkdir(parents=True, exist_ok=True)
        _write_default_binding(tmp_path, {"review": "review"})
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "review",
                        "input": {"text": "seed"},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": f"${{nodes.analyse.{downstream_key}}}"},
                    },
                }
            ),
        )

    def test_declared_contract_output_key_accepted(self, tmp_path: Path):
        # A downstream reference to one of the agent's contract-declared
        # output keys must pass startup validation -- the key IS correctly
        # addressable at runtime via the MCP write_output/read_input
        # contract, so static validation must recognise it too.
        pipeline_path = self._write_agent_pipeline(tmp_path, "decision")

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"

    def test_undeclared_contract_output_key_rejected(self, tmp_path: Path):
        # A key the contract never declares is still rejected, naming the
        # declared outputs.
        pipeline_path = self._write_agent_pipeline(tmp_path, "verdict")

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'verdict'" in message
        assert "does not declare output 'verdict'" in message
        assert "'decision'" in message
        assert "'review'" in message

    def test_missing_contract_degrades_to_generic_channel_error(self, tmp_path: Path):
        # No contract file is written for 'review' -- the resolver cannot
        # load it, so this check must degrade to the pre-existing generic
        # 'only has output channel' fallback rather than raising a second,
        # noisier error, or crashing validation itself. (Startup separately
        # reports the missing contract via agent-directory validation with
        # its own clearer error; both errors are collected together.)
        _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "review",
                        "input": {"text": "seed"},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.analyse.decision}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path=tmp_path / "pipeline.yaml")

        message = str(exc_info.value)
        assert "only has output channel 'output'" in message


class TestStreamingMockAgentTypedOutputThroughEngine:
    """bug-003: a streaming mock-agent node with a typed-output contract must
    complete through the engine's typed-output validation.

    Regression coverage for the gap that let bug-003 ship: earlier unit tests
    stubbed around ``execute_node``, so the engine's JSON validation of the
    node's final output was never exercised for the streaming mock path. This
    test drives ``_execute_mock_agent`` for real (only the mock-agent
    subprocess is faked) through ``run_pipeline`` so the multi-line stdout
    (reasoning/tool-call lines + a trailing JSON payload) flows into the
    engine's typed-output validation. It asserts the node completes, the stored
    final output is ONLY the trailing JSON payload (AC-006 — identical to a
    non-streaming run), and the reasoning lines are persisted as ordered
    incremental chunks.
    """

    # Mirrors packs/reference/mock-workflows/example-stream-reason.yaml.
    _MOCK_STDOUT = (
        "Reasoning: reading the upstream input to understand the request.\n"
        "[tool] write_output — recording the processed result.\n"
        "Reasoning: composing the final structured answer.\n"
        '{"processed_output": "Streamed reasoning through the example agent."}\n'
    )

    def _setup_streaming_agent_pipeline(self, tmp_path: Path) -> Path:
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        # No `output:` block: the fake mock-agent stand-in below is a bare
        # `cat` script that never speaks MCP, so a typed contract (whose
        # values REQ-PIPELINE-033 now sources from `write_output` calls
        # collected in the run-scoped variable store, not from parsing
        # stdout) would fail validation with "no output written". This test's
        # actual subject — streaming multi-line stdout resolving to the
        # correct final result (AC-006) and ordered reasoning chunks
        # (bug-003) — is exercised independently of typed-output validation.
        (contracts_dir / "stream-reason.json").write_text(
            json.dumps({"name": "stream-reason", "input": "text"})
        )
        (tmp_path / ".artalized" / "nodes" / "stream-reason").mkdir(parents=True, exist_ok=True)
        # The mock workflow file must exist for the mock ai_tool startup check;
        # its body is irrelevant here because the mock-agent subprocess is faked.
        mock_workflows_dir = tmp_path / ".artalized" / "mock-workflows"
        mock_workflows_dir.mkdir(parents=True, exist_ok=True)
        (mock_workflows_dir / "stream-reason.yaml").write_text(
            yaml.dump({"name": "stream-reason", "stdout": []})
        )
        # Streaming-enabled mock binding: ai_tool artalized-mock-agent selects
        # the mock path, streaming: true selects the incremental-chunk path.
        bindings_dir = tmp_path / ".artalized" / "bindings"
        bindings_dir.mkdir(parents=True, exist_ok=True)
        (bindings_dir / "test-pipeline.default.binding.yaml").write_text(
            yaml.dump(
                {
                    "binding": {
                        "pipeline": "test-pipeline",
                        "profile": "default",
                        "ai_tool": "artalized-mock-agent",
                        "streaming": True,
                        "resolve": {"stream-reason": "mock:stream-reason"},
                    }
                }
            )
        )
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "reason": {
                        "type": "agent",
                        "contract": "stream-reason",
                        # REQ-PIPELINE-070: the contract declares input
                        # 'text', so the node's input map must supply it.
                        "input": {"text": "seed"},
                    }
                }
            ),
        )

    def _fake_mock_exe(self, tmp_path: Path) -> str:
        """Write an executable stand-in for the artalized-mock-agent binary that
        flushes the multi-line stdout so the streaming reader consumes it live.

        The streaming path uses ``asyncio.create_subprocess_exec`` (not
        ``subprocess.run``), so the mock must be a real executable rather than a
        patched return value; it ignores all CLI args and just emits stdout.
        """
        stdout_file = tmp_path / "mock_stdout.txt"
        stdout_file.write_text(self._MOCK_STDOUT, encoding="utf-8")
        exe = tmp_path / "fake_mock_agent.sh"
        exe.write_text(f'#!/bin/sh\ncat "{stdout_file}"\n', encoding="utf-8")
        exe.chmod(0o755)
        return str(exe)

    def test_streaming_mock_agent_completes_and_validates(self, tmp_path: Path):
        pipeline_path = self._setup_streaming_agent_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-stream-typed")
        identity_store = _make_identity_store(tmp_path)
        db_path = tmp_path / "identity.db"
        branch = identity_store.get_or_create_branch("pipe-stream-typed", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-stream-typed",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-stream",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        with patch(
            "artalized_pipeline.runner._resolve_mock_agent_exe",
            return_value=self._fake_mock_exe(tmp_path),
        ):
            run_pipeline(
                "pipe-stream-typed",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
                hitl_db_path=db_path,
            )

        # The node completed: engine typed-output validation saw the JSON
        # payload, not the leading "Reasoning:" text (the bug-003 failure).
        assert store.get_pipeline("pipe-stream-typed")["status"] == "complete"

        # AC-006: the stored final output is ONLY the trailing structured line,
        # not the leading "Reasoning:"/"[tool]" lines (the bug-003 failure).
        assert store.get_node_output("pipe-stream-typed", "reason", run_id=run["id"]) == (
            '{"processed_output": "Streamed reasoning through the example agent."}'
        )

        # The reasoning/tool-call lines are persisted as ordered incremental
        # chunks (all four lines, in order).
        chunks = identity_store.list_output_chunks_for_run(run["id"])
        contents = [c["content"] for c in chunks]
        assert contents == [
            "Reasoning: reading the upstream input to understand the request.",
            "[tool] write_output — recording the processed result.",
            "Reasoning: composing the final structured answer.",
            '{"processed_output": "Streamed reasoning through the example agent."}',
        ]


class TestInteractiveStreamingAgentAcrossHumanInputPauses:
    """bug-001: engine-level regression coverage for AC-001 -- an interactive
    agent node's reasoning/tool-call output must stream and persist around
    and *between* its ``human_input`` pauses, not just for a non-interactive
    streaming node (``TestStreamingMockAgentTypedOutputThroughEngine`` above).

    Neither existing layer closes this gap: the parse-only reference-pack
    smoke test in ``TestExamplePackPipelines`` never runs the pipeline, and
    the e2e scenario at ``packs/reference/tests/example-interactive-agent-
    streaming.yaml`` drives HITL state transitions without ever inspecting
    chunk content. A regression that gated streaming on
    ``not node.interactive`` would leave every one of those green.

    Drives the real engine end to end through ``run_pipeline``. The fake
    ``artalized-mock-agent`` stand-in resolves its own ``node_run_id`` off the
    run id and node id it is given the exact same way the real MCP server's
    ``human_input`` tool handler does (``(run_id, node_id) -> node_runs.id``,
    mirroring ``server/artalized_server/store.py::get_node_run_id_for``), then
    opens two genuine ``hitl_items`` pauses directly against the shared state
    DB -- the same table/columns/status value ``_insert_dialog_item`` and the
    real ``human_input`` tool handler use -- so the shared e2e-harness
    ``ScriptedHitlResolver`` answers them exactly as it answers a real
    interactive script node.
    """

    _CONTRACT = "interactive-stream-reason"
    _MOCK_SKILL = "example-interactive-streaming-regression"

    # The fake exe never imports artalized_pipeline/artalized_server (a
    # subprocess stand-in for the real mock-agent binary shouldn't need to),
    # so the (run_id, node_id) -> node_runs.id lookup and the hitl_items
    # insert are reimplemented here in raw sqlite3 against the shared state
    # DB, mirroring the production queries cited in the class docstring.
    _FAKE_EXE_SOURCE = """#!/usr/bin/env python3
import json
import sqlite3
import sys
import time
import uuid


run_id, node_id, db_path = @IDENTITY@


def _connect():
    conn = sqlite3.connect(db_path, timeout=10)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS hitl_items ("
        "id TEXT, pipeline_id TEXT, content TEXT, status TEXT, response TEXT,"
        " created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT,"
        " node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0,"
        " content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
    )
    conn.commit()
    return conn


def _emit(line):
    sys.stdout.write(line + "\\n")
    sys.stdout.flush()


conn = _connect()
node_run_id = None
for _ in range(200):
    row = conn.execute(
        "SELECT id FROM node_runs WHERE run_id = ? AND node_id = ? "
        "ORDER BY start_timestamp DESC LIMIT 1",
        (run_id, node_id),
    ).fetchone()
    if row is not None:
        node_run_id = row[0]
        break
    time.sleep(0.02)
if node_run_id is None:
    sys.stderr.write("node_run row never appeared for this node\\n")
    sys.exit(1)

pipeline_row = conn.execute(
    "SELECT pipeline_id FROM runs WHERE id = ?", (run_id,)
).fetchone()
pipeline_id = pipeline_row[0] if pipeline_row else run_id


def _pause(prompt, turn_index):
    item_id = str(uuid.uuid4())
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    conn.execute(
        "INSERT INTO hitl_items "
        "(id, pipeline_id, content, status, response, created_at, updated_at,"
        " run_id, node_run_id, node_label, turn_index, content_blocks) "
        "VALUES (?, ?, ?, 'pending', NULL, ?, ?, ?, ?, ?, ?, NULL)",
        (item_id, pipeline_id, prompt, now, now, run_id, node_run_id, node_id, turn_index),
    )
    conn.execute(
        "UPDATE node_runs SET status = 'hitl_needed' WHERE id = ?", (node_run_id,)
    )
    conn.commit()
    response = None
    for _ in range(1000):
        row = conn.execute(
            "SELECT status, response FROM hitl_items WHERE id = ?", (item_id,)
        ).fetchone()
        if row is not None and row[0] == "resolved":
            response = row[1]
            break
        time.sleep(0.02)
    conn.execute(
        "UPDATE node_runs SET status = 'running' WHERE id = ?", (node_run_id,)
    )
    conn.commit()
    return response


_emit("Reasoning: preparing to greet the human and ask their name.")
name = _pause("What is your name?", 0)
_emit("[tool] lookup_greeting(" + str(name) + ")")
_emit("Reasoning: the name is known; now asking about a destination.")
destination = _pause("Where would you like to travel?", 1)
_emit("Reasoning: composing the final structured answer.")
_emit(json.dumps({"processed_output": "Planning a trip to " + str(destination) + "."}))
conn.close()
"""

    def _setup_pipeline(self, tmp_path: Path) -> Path:
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        # No `output:` block -- see TestStreamingMockAgentTypedOutputThroughEngine's
        # identical note: a typed contract would fail validation against this
        # fake exe, which never speaks MCP write_output. This test's subject
        # (streaming persistence across human_input pauses) is independent of
        # typed-output validation.
        (contracts_dir / f"{self._CONTRACT}.json").write_text(
            json.dumps({"name": self._CONTRACT, "input": "text"})
        )
        (tmp_path / ".artalized" / "nodes" / self._CONTRACT).mkdir(parents=True, exist_ok=True)
        # The startup binding-agent validator (mock ai_tool bindings must
        # resolve to an existing mock-workflows/<name>.yaml) only checks the
        # file exists; its body is irrelevant -- the fake exe below never
        # reads it, the scripted dialogue lives entirely in the exe.
        mock_workflows_dir = tmp_path / ".artalized" / "mock-workflows"
        mock_workflows_dir.mkdir(parents=True, exist_ok=True)
        (mock_workflows_dir / f"{self._MOCK_SKILL}.yaml").write_text(
            yaml.dump({"name": self._MOCK_SKILL, "stdout": []})
        )
        # Streaming-enabled mock binding on an interactive: true node --
        # exactly the REQ-PIPELINE-059 construct.
        bindings_dir = tmp_path / ".artalized" / "bindings"
        bindings_dir.mkdir(parents=True, exist_ok=True)
        (bindings_dir / "test-pipeline.default.binding.yaml").write_text(
            yaml.dump(
                {
                    "binding": {
                        "pipeline": "test-pipeline",
                        "profile": "default",
                        "ai_tool": "artalized-mock-agent",
                        "streaming": True,
                        "resolve": {self._CONTRACT: f"mock:{self._MOCK_SKILL}"},
                    }
                }
            )
        )
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "converse": {
                        "type": "agent",
                        "contract": self._CONTRACT,
                        "interactive": True,
                        # REQ-PIPELINE-070: the contract declares input
                        # 'text', so the node's input map must supply it.
                        "input": {"text": "seed"},
                    }
                }
            ),
        )

    def _fake_interactive_mock_exe(self, tmp_path: Path, run_id: str, db_path: Path) -> str:
        """Write the interactive stand-in described in ``_FAKE_EXE_SOURCE``."""
        exe = tmp_path / "fake_interactive_mock_agent.py"
        identity = repr((run_id, "converse", str(db_path)))
        exe.write_text(self._FAKE_EXE_SOURCE.replace("@IDENTITY@", identity), encoding="utf-8")
        exe.chmod(0o755)
        return str(exe)

    def test_streaming_persists_reasoning_across_human_input_pauses(self, tmp_path: Path):
        pipeline_path = self._setup_pipeline(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "pipe-interactive-stream")
        identity_store = _make_identity_store(tmp_path)
        db_path = tmp_path / "identity.db"
        branch = identity_store.get_or_create_branch("pipe-interactive-stream", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-interactive-stream",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-interactive-stream",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        # Answers the two human_input turns in declared order, exactly as a
        # real human supervisor would (REQ-PIPELINE-048).
        resolver = _ScriptedHitlResolver(db_path, ["Ada", "Tokyo"])
        resolver.start()
        try:
            with patch(
                "artalized_pipeline.runner._resolve_mock_agent_exe",
                return_value=self._fake_interactive_mock_exe(tmp_path, run["id"], db_path),
            ):
                run_pipeline(
                    "pipe-interactive-stream",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                    hitl_db_path=db_path,
                )
        finally:
            resolver.stop()

        # AC-007: the dialogue itself completed -- both turns were opened and
        # answered, and the node reached a normal completion.
        assert resolver.answered_count == 2
        assert store.get_pipeline("pipe-interactive-stream")["status"] == "complete"

        # AC-006 parity: the stored final output is ONLY the trailing
        # structured line, reflecting the most recent human reply -- not any
        # of the interleaved reasoning/tool-call text.
        assert (
            store.get_node_output("pipe-interactive-stream", "converse", run_id=run["id"])
            == '{"processed_output": "Planning a trip to Tokyo."}'
        )

        # AC-001: reasoning/tool-call lines are persisted as ordered
        # incremental chunks, spanning BOTH human_input pause boundaries --
        # the exact regression bug-001 flags as uncovered.
        chunks = identity_store.list_output_chunks_for_run(run["id"])
        contents = [c["content"] for c in chunks]
        assert contents == [
            "Reasoning: preparing to greet the human and ask their name.",
            "[tool] lookup_greeting(Ada)",
            "Reasoning: the name is known; now asking about a destination.",
            "Reasoning: composing the final structured answer.",
            '{"processed_output": "Planning a trip to Tokyo."}',
        ]


class TestScriptOutputsValidation:
    """Startup validation checks for the 'outputs' block (AC-004, AC-006)."""

    def test_output_file_mode_missing_expression_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {"mode": "output_file", "map": {"pass": "ok_branch"}},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.ok_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "expression" in str(exc_info.value)

    def test_expression_with_return_code_mode_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"success": "ok_branch"},
                            "expression": "$.field",
                        },
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.ok_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "expression" in str(exc_info.value)

    def test_duplicate_output_names_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"success": "same_branch", "failure": "same_branch"},
                        },
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.same_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "same_branch" in str(exc_info.value)

    def test_default_duplicating_map_output_name_rejected(self, tmp_path: Path):
        # bug-001: a `default` re-declaring an output name that a map key already
        # produces is the same duplicate the UI editor rejects
        # ("duplicate output name 'noop'"). The engine startup validator must
        # reject it too — this is the exact pre-fix git-commit.yaml shape
        # (`map: no-changes: noop` + `default: noop`) that escaped a green suite.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "stdout",
                            "map": {
                                "has-changes": "proceed",
                                "no-changes": "noop",
                            },
                            "default": "noop",
                        },
                    },
                    "consumer_proceed": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.proceed}"},
                    },
                    "consumer_noop": {
                        "type": "script",
                        "script": "d.sh",
                        "input": {"data": "${nodes.s.noop}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "noop" in str(exc_info.value)

    def test_distinct_default_and_map_output_names_accepted(self, tmp_path: Path):
        # The fix keeps the map/default split with DISTINCT names (the
        # git-optimize / fixed git-commit pattern): `map: has-changes: proceed`
        # + `default: noop`. Two distinct output names must validate cleanly.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "stdout",
                            "map": {"has-changes": "proceed"},
                            "default": "noop",
                        },
                    },
                    "consumer_proceed": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.proceed}"},
                    },
                    "consumer_noop": {
                        "type": "script",
                        "script": "d.sh",
                        "input": {"data": "${nodes.s.noop}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "s")
        assert node.outputs_config is not None
        assert node.outputs_config.default == "noop"
        assert node.outputs_config.map == {"has-changes": "proceed"}

    def test_reserved_words_in_stdout_mode_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "stdout",
                            "map": {"success": "ok_branch", "FAIL": "err_branch"},
                        },
                    },
                    "consumer_ok": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.ok_branch}"},
                    },
                    "consumer_err": {
                        "type": "script",
                        "script": "d.sh",
                        "input": {"data": "${nodes.s.err_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "success" in str(exc_info.value) or "failure" in str(exc_info.value)

    def test_undeclared_output_channel_referenced_by_downstream_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"success": "ok_branch"},
                        },
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.nonexistent_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "nonexistent_branch" in str(exc_info.value)

    def test_declared_output_with_no_consumer_rejected(self, tmp_path: Path):
        # AC-004: every declared output name must have at least one downstream consumer.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"success": "ok_branch", "failure": "err_branch"},
                        },
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.ok_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "err_branch" in str(exc_info.value)

    def test_all_declared_outputs_consumed_accepted(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"success": "ok_branch", "failure": "err_branch"},
                        },
                    },
                    "ok_consumer": {
                        "type": "script",
                        "script": "ok.sh",
                        "input": {"data": "${nodes.s.ok_branch}"},
                    },
                    "err_consumer": {
                        "type": "script",
                        "script": "err.sh",
                        "input": {"data": "${nodes.s.err_branch}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config is not None
        s = next(n for n in config.nodes if n.id == "s")
        assert s.outputs_config is not None

    def test_default_output_name_also_needs_consumer(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "stdout",
                            "map": {"PASS": "pass_branch"},
                            "default": "catch_all_branch",
                        },
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.pass_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "catch_all_branch" in str(exc_info.value)

    def test_unreachable_return_code_pattern_rejected(self, tmp_path: Path):
        """REQ-UI-023 feedback Bug #5: free-form pattern keys under return_code mode.

        Under ``return_code`` the runtime in ``_match_return_code`` only matches
        integer-literal keys (against the exit code) or the reserved words
        ``success``/``failure``. Free-form strings (``validated``, ``xyzzy``)
        parse fine, the YAML round-trips, and the engine previously accepted
        them — but the branch never fires. Registration must now reject these
        keys at the Fail Fast gate so externally-edited YAML cannot smuggle a
        dead branch past the UI guard.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"xyzzy": "ok_branch"},
                        },
                    },
                    "consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.ok_branch}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "'xyzzy' is unreachable" in message
        assert "integer literal exit code" in message

    def test_return_code_integer_literal_and_reserved_words_accepted(self, tmp_path: Path):
        """Integer-literal keys and ``success``/``failure`` reserved words pass."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "s": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {
                            "mode": "return_code",
                            "map": {
                                "0": "ok_branch",
                                "success": "ok_alias",
                                "failure": "err_branch",
                            },
                        },
                    },
                    "ok_consumer": {
                        "type": "script",
                        "script": "a.sh",
                        "input": {"data": "${nodes.s.ok_branch}"},
                    },
                    "ok_alias_consumer": {
                        "type": "script",
                        "script": "b.sh",
                        "input": {"data": "${nodes.s.ok_alias}"},
                    },
                    "err_consumer": {
                        "type": "script",
                        "script": "c.sh",
                        "input": {"data": "${nodes.s.err_branch}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config is not None
        node = next(n for n in config.nodes if n.id == "s")
        assert node.outputs_config is not None
        assert set(node.outputs_config.map.keys()) == {"0", "success", "failure"}


# ---------------------------------------------------------------------------
# REQ-PIPELINE-029: author short IDs with stable UUID identity
# ---------------------------------------------------------------------------


class TestShortIdValidation:
    """AC-001, AC-008: validate dict-key format at registration."""

    def test_uuid_as_dict_key_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "0555bbc4-1e00-41ae-9cc2-ed95ce3b5f2e": {
                        "type": "start",
                        "run_lane": "main",
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)
        msg = str(exc_info.value)
        assert "looks like a UUID" in msg
        assert "0555bbc4-1e00-41ae-9cc2-ed95ce3b5f2e" in msg
        assert "uuid:" in msg

    def test_kebab_case_key_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"my-step": {"type": "start", "run_lane": "main"}}),
        )
        with pytest.raises(PipelineStartupError, match="short-ID format"):
            load_pipeline_config(pipeline_path)

    def test_uppercase_key_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"MyStep": {"type": "start", "run_lane": "main"}}),
        )
        with pytest.raises(PipelineStartupError, match="short-ID format"):
            load_pipeline_config(pipeline_path)

    def test_overlong_key_rejected(self, tmp_path):
        long_key = "a" + "b" * 64
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({long_key: {"type": "start", "run_lane": "main"}}),
        )
        with pytest.raises(PipelineStartupError, match="64-character"):
            load_pipeline_config(pipeline_path)

    @pytest.mark.parametrize("reserved", ["pipeline", "nodes", "item", "start", "end"])
    def test_reserved_keys_rejected(self, tmp_path, reserved):
        # AC-008: each reserved word triggers a structured rejection.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({reserved: {"type": "start", "run_lane": "main"}}),
        )
        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)
        msg = str(exc_info.value)
        assert "reserved" in msg
        assert reserved in msg

    def test_valid_short_ids_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "step_one": {
                        "type": "agent",
                        "contract": "noop",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "step42": {
                        "type": "agent",
                        "contract": "noop",
                        "input": {"upstream_output": "${nodes.step_one.output}"},
                    },
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert {n.id for n in config.nodes} == {"begin", "step_one", "step42"}


class TestUuidSiblingField:
    """AC-001: parse the uuid: sibling field."""

    def test_uuid_sibling_field_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "begin": {
                        "type": "start",
                        "run_lane": "main",
                        "uuid": "0555bbc4-1e00-41ae-9cc2-ed95ce3b5f2e",
                    }
                }
            ),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "begin")
        assert node.uuid == "0555bbc4-1e00-41ae-9cc2-ed95ce3b5f2e"

    def test_missing_uuid_sibling_falls_back_to_short_id(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"begin": {"type": "start", "run_lane": "main"}}),
        )
        config = load_pipeline_config(pipeline_path)
        node = next(n for n in config.nodes if n.id == "begin")
        assert node.uuid is None

    def test_malformed_uuid_sibling_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "begin": {
                        "type": "start",
                        "run_lane": "main",
                        "uuid": "not-a-uuid",
                    }
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="'uuid' must be a v4 UUID"):
            load_pipeline_config(pipeline_path)


class TestMissingStorageUuidWarning:
    """arch-002: an LLM-invoking node without ``uuid:`` gets a non-fatal
    startup warning surfacing the AC-001a short-ID storage-key fallback."""

    def test_agent_without_uuid_warns(self, tmp_path, capsys):
        _write_model_mapping(tmp_path)
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"doer": {"type": "agent", "prompt": "Summarise the input."}}),
        )

        validate_pipeline_startup(tmp_path, pipeline_path)

        stderr = capsys.readouterr().err
        assert "node 'doer' has no 'uuid:' field" in stderr
        assert "AC-001a" in stderr

    def test_agent_with_uuid_does_not_warn(self, tmp_path, capsys):
        _write_model_mapping(tmp_path)
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "doer": {
                        "type": "agent",
                        "prompt": "Summarise the input.",
                        "uuid": "0555bbc4-1e00-41ae-9cc2-ed95ce3b5f2e",
                    }
                }
            ),
        )

        validate_pipeline_startup(tmp_path, pipeline_path)

        stderr = capsys.readouterr().err
        assert "has no 'uuid:' field" not in stderr

    def test_script_node_without_uuid_does_not_warn(self, tmp_path, capsys):
        """Non-LLM-invoking node types are not subject to AC-001a at all."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"produce": {"type": "script", "script": "echo hi"}}),
        )

        validate_pipeline_startup(tmp_path, pipeline_path)

        stderr = capsys.readouterr().err
        assert "has no 'uuid:' field" not in stderr


class TestDuplicateShortId:
    """AC-002: duplicate dict keys rejected by the no-dups YAML loader."""

    def test_duplicate_short_ids_rejected(self, tmp_path):
        # Two literal short IDs of the same value in YAML produce a duplicate
        # mapping key, which the engine's no-dups loader catches at parse time.
        pipeline_path = tmp_path / "pipeline.yaml"
        pipeline_path.write_text(
            """
pipeline:
  id: t
  ai_tool: noop
  nodes:
    build:
      type: start
      run_lane: main
    build:
      type: agent
      skill: noop
"""
        )
        with pytest.raises(PipelineStartupError, match="duplicate key 'build'"):
            load_pipeline_config(pipeline_path)

    def test_duplicate_key_inside_input_block_reports_location(self, tmp_path):
        # The no-dups loader applies to every YAML mapping, not just the
        # `nodes:` block. A duplicate key inside `input:` is reported as
        # a generic mapping duplicate (not misread as a duplicate node ID),
        # and the error names the offending line so the author can find it.
        pipeline_path = tmp_path / "pipeline.yaml"
        pipeline_path.write_text(
            """
pipeline:
  id: t
  ai_tool: noop
  nodes:
    seed:
      type: start
      run_lane: main
    consumer:
      type: agent
      skill: noop
      input:
        x: "${nodes.seed.output}"
        x: "${nodes.seed.output}"
"""
        )
        with pytest.raises(PipelineStartupError) as excinfo:
            load_pipeline_config(pipeline_path)
        message = str(excinfo.value)
        assert "duplicate key 'x'" in message
        assert "node key" not in message  # must not mis-label as a node-id duplicate
        assert "at line " in message


class TestStorageKeyUuid:
    """AC-003, AC-004: storage rows key by uuid; resume after rename works."""

    def _make_store(self, root):
        store_path = root / "engine.db"
        store = SQLiteStateStore(store_path)
        store.register_pipeline("pipe-029", "/tmp/test", "test")
        return store

    def test_node_with_uuid_stores_under_uuid_key(self, tmp_path):
        node_uuid = "55555555-5555-4555-8555-555555555555"
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "build": {
                        "type": "start",
                        "run_lane": "main",
                        "uuid": node_uuid,
                    }
                }
            ),
        )
        store = self._make_store(tmp_path)
        run_pipeline("pipe-029", pipeline_path, tmp_path, store)
        # Storage row keyed by uuid; short_id captured alongside (AC-003).
        assert store.get_node_output("pipe-029", node_uuid) == ""
        assert store.get_node_output("pipe-029", "build") is None

    def test_resume_after_short_id_rename_reuses_state(self, tmp_path):
        # AC-004: a script node carrying a `uuid:` sibling is executed in run
        # 1; rename its short ID in run 2 (keep the uuid) and the engine must
        # NOT call execute_node again, because the storage key (uuid) is
        # already in the completed set.
        #
        # This test explicitly avoids using a START node — START nodes auto-
        # complete via `record_node_complete` without ever invoking
        # execute_node, which makes any `executed == []` assertion vacuous.
        node_uuid = "66666666-6666-4666-8666-666666666666"

        first_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "original_name": {
                        "type": "script",
                        "script": "echo first",
                        "uuid": node_uuid,
                    }
                }
            ),
        )
        store = self._make_store(tmp_path)

        executed_first: list[str] = []

        def fake_execute_first(node, *args, **kwargs):
            executed_first.append(node.id)
            return "first-output", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute_first):
            run_pipeline("pipe-029", first_path, tmp_path, store)

        # Sanity: the script node really did go through execute_node, and the
        # storage key (uuid) is in the completed set.
        assert executed_first == ["original_name"]
        assert node_uuid in store.get_completed_node_ids("pipe-029")
        # The output is keyed by the uuid storage key (AC-003).
        assert store.get_node_output("pipe-029", node_uuid) == "first-output"

        # Rename the short ID in YAML, keep the uuid. Run 2 must skip the
        # node entirely — execute_node is NOT called.
        renamed_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "renamed_step": {
                        "type": "script",
                        "script": "echo second",
                        "uuid": node_uuid,
                    }
                }
            ),
        )

        executed_after_rename: list[str] = []

        def fake_execute_after_rename(node, *args, **kwargs):
            executed_after_rename.append(node.id)
            return "second-output", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute_after_rename):
            run_pipeline("pipe-029", renamed_path, tmp_path, store)

        # The uuid storage key was already complete — the renamed node MUST
        # have been skipped.
        assert executed_after_rename == []
        # The persisted output from run 1 is still keyed by the uuid and
        # unchanged (no re-execution overwrote it with "second-output").
        assert store.get_node_output("pipe-029", node_uuid) == "first-output"
        # The new short ID is NOT a storage key on its own — the run state
        # remains UUID-anchored across the rename (AC-003 invariant).
        assert store.get_node_output("pipe-029", "renamed_step") is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-035: Pipeline inputs: declaration block and registration validation
# ---------------------------------------------------------------------------


def _pipeline_with_inputs(nodes: dict, inputs: dict, variables: dict | None = None) -> dict:
    """Build a minimal pipeline dict with an ``inputs:`` block."""
    cfg: dict = {"id": "test-pipeline", "nodes": nodes, "inputs": inputs}
    if variables:
        cfg["variables"] = variables
    return {"pipeline": cfg}


def _hitl_node_pair(
    input_id: str = "approval",
    label: str = "Approve?",
    type_: str = "choice",
    from_ref: str | None = None,
) -> dict:
    """Build an interactive script node for inputs: tests (REQ-PIPELINE-027 model).

    Uses ``type: script + interactive: true`` per REQ-PIPELINE-027. ``input_id``
    and ``type_`` are accepted for call-site compatibility but are unused — the
    link between an ``inputs:`` declaration and its interactive node is now
    expressed solely via ``hitl_node: <node_id>``, not via a ``hitl:`` block.
    """
    node: dict = {
        "type": "script",
        "interactive": True,
        "script": "echo ok",
        "label": label,
    }
    if from_ref is not None:
        node_ref, _, channel = from_ref.partition(".")
        node["input"] = {"upstream_output": f"${{nodes.{node_ref}.{channel}}}"}
    return node


class TestPipelineInputsParsing:
    """AC-001: Pipeline YAML schema accepts an ``inputs:`` block (REQ-PIPELINE-035)."""

    def test_inputs_block_parsed_with_external_source(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "run_id": {
                        "type": "text",
                        "label": "Run identifier",
                        "source": "external",
                    }
                },
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert "run_id" in config.inputs
        entry = config.inputs["run_id"]
        assert entry.type == PipelineInputType.TEXT
        assert entry.label == "Run identifier"
        assert entry.source == "external"
        assert entry.hitl_node is None
        assert entry.default is None

    def test_inputs_block_parsed_with_hitl_source(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "gate": _hitl_node_pair(input_id="approval", type_="choice"),
                },
                inputs={
                    "approval": {
                        "type": "choice",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "gate",
                        "choices": ["Yes", "No"],
                    }
                },
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert "approval" in config.inputs
        entry = config.inputs["approval"]
        assert entry.type == PipelineInputType.CHOICE
        assert entry.source == "hitl"
        assert entry.hitl_node == "gate"
        assert entry.choices == ["Yes", "No"]

    def test_all_four_types_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "txt": {"type": "text", "label": "T", "source": "external"},
                    "num": {"type": "number", "label": "N", "source": "external"},
                    "boo": {"type": "boolean", "label": "B", "source": "external"},
                    "cho": {
                        "type": "choice",
                        "label": "C",
                        "source": "external",
                        "choices": ["a", "b"],
                    },
                },
            ),
        )
        config = load_pipeline_config(pipeline_path)
        types = {k: v.type for k, v in config.inputs.items()}
        assert types == {
            "txt": PipelineInputType.TEXT,
            "num": PipelineInputType.NUMBER,
            "boo": PipelineInputType.BOOLEAN,
            "cho": PipelineInputType.CHOICE,
        }

    def test_default_value_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "env": {
                        "type": "text",
                        "label": "Environment",
                        "source": "external",
                        "default": "staging",
                    }
                },
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert config.inputs["env"].default == "staging"

    def test_invalid_type_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={"x": {"type": "file_ref", "label": "L", "source": "external"}},
            ),
        )
        with pytest.raises(PipelineStartupError, match="type.*must be one of"):
            load_pipeline_config(pipeline_path)

    def test_invalid_source_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={"x": {"type": "text", "label": "L", "source": "other"}},
            ),
        )
        with pytest.raises(PipelineStartupError, match="source.*must be one of"):
            load_pipeline_config(pipeline_path)

    def test_hitl_source_without_hitl_node_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={"x": {"type": "text", "label": "L", "source": "hitl"}},
            ),
        )
        with pytest.raises(PipelineStartupError, match="hitl_node.*required"):
            load_pipeline_config(pipeline_path)

    def test_hitl_node_on_external_source_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "x": {
                        "type": "text",
                        "label": "L",
                        "source": "external",
                        "hitl_node": "step",
                    }
                },
            ),
        )
        with pytest.raises(
            PipelineStartupError, match="hitl_node.*only valid when source is 'hitl'"
        ):
            load_pipeline_config(pipeline_path)

    def test_choice_without_choices_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={"x": {"type": "choice", "label": "L", "source": "external"}},
            ),
        )
        with pytest.raises(PipelineStartupError, match="choices.*non-empty list"):
            load_pipeline_config(pipeline_path)

    def test_no_inputs_block_yields_empty_dict(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        config = load_pipeline_config(pipeline_path)
        assert config.inputs == {}


class TestSessionInputParsing:
    """REQ-PIPELINE-079 AC-001, AC-006: the cross-boundary 'type: session' input."""

    def test_session_input_with_caller_source_parsed(self):
        from artalized_pipeline.engine import _parse_pipeline_inputs
        from artalized_pipeline.models import PipelineInputSource, PipelineInputType

        parsed = _parse_pipeline_inputs(
            {
                "parent_session": {
                    "type": "session",
                    "label": "Parent session",
                    "source": "caller",
                }
            }
        )

        assert parsed["parent_session"].type == PipelineInputType.SESSION
        assert parsed["parent_session"].source == PipelineInputSource.CALLER
        assert parsed["parent_session"].choices is None
        assert parsed["parent_session"].default is None

    def test_session_input_with_wrong_source_rejected(self):
        from artalized_pipeline.engine import _parse_pipeline_inputs

        with pytest.raises(PipelineStartupError, match="'source: caller'"):
            _parse_pipeline_inputs(
                {
                    "parent_session": {
                        "type": "session",
                        "label": "Parent session",
                        "source": "external",
                    }
                }
            )

    def test_caller_source_on_non_session_type_rejected(self):
        from artalized_pipeline.engine import _parse_pipeline_inputs

        with pytest.raises(PipelineStartupError, match="type is 'session'"):
            _parse_pipeline_inputs(
                {
                    "env": {
                        "type": "text",
                        "label": "Env",
                        "source": "caller",
                    }
                }
            )

    def test_session_input_with_choices_rejected(self):
        from artalized_pipeline.engine import _parse_pipeline_inputs

        with pytest.raises(PipelineStartupError, match="'choices'"):
            _parse_pipeline_inputs(
                {
                    "parent_session": {
                        "type": "session",
                        "label": "Parent session",
                        "source": "caller",
                        "choices": ["a", "b"],
                    }
                }
            )

    def test_session_input_with_default_rejected(self):
        from artalized_pipeline.engine import _parse_pipeline_inputs

        with pytest.raises(PipelineStartupError, match="'default'"):
            _parse_pipeline_inputs(
                {
                    "parent_session": {
                        "type": "session",
                        "label": "Parent session",
                        "source": "caller",
                        "default": "abc",
                    }
                }
            )

    def test_duplicate_session_inputs_rejected(self):
        from artalized_pipeline.engine import _parse_pipeline_inputs

        with pytest.raises(PipelineStartupError, match="at most one 'type: session'"):
            _parse_pipeline_inputs(
                {
                    "first_session": {
                        "type": "session",
                        "label": "First",
                        "source": "caller",
                    },
                    "second_session": {
                        "type": "session",
                        "label": "Second",
                        "source": "caller",
                    },
                }
            )

    def test_session_input_absent_from_input_descriptors(self, tmp_path):
        _write_contract(tmp_path, "c.impl")
        _write_default_binding(tmp_path, {"c.impl": "c.impl"})
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "inputs.parent_session",
                    }
                },
                inputs={
                    "parent_session": {
                        "type": "session",
                        "label": "Parent session",
                        "source": "caller",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert scan_input_descriptors(config) == []

    def test_session_input_not_required_by_payload_validation(self, tmp_path):
        _write_contract(tmp_path, "c.impl")
        _write_default_binding(tmp_path, {"c.impl": "c.impl"})
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "agent",
                        "contract": "c.impl",
                        "context": "shared",
                        "base_session": "inputs.parent_session",
                    }
                },
                inputs={
                    "parent_session": {
                        "type": "session",
                        "label": "Parent session",
                        "source": "caller",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        errors = validate_inputs_payload(config, {})
        assert errors == []


class TestPipelineInputsRegistrationValidation:
    """AC-003, AC-004, AC-005: registration validates inputs references and HITL links."""

    def test_pipeline_ref_resolves_to_inputs_entry(self, tmp_path):
        # AC-003: ${pipeline.X} is valid when X is declared in inputs: (not just variables:)
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${pipeline.run_env}"},
                    }
                },
                inputs={
                    "run_env": {
                        "type": "text",
                        "label": "Run environment",
                        "source": "external",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert "run_env" in config.inputs

    def test_missing_pipeline_ref_still_rejected(self, tmp_path):
        # AC-003: ${pipeline.X} that is neither in variables nor inputs is rejected.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${pipeline.nonexistent}"},
                    }
                },
                inputs={
                    "other_key": {
                        "type": "text",
                        "label": "L",
                        "source": "external",
                    }
                },
            ),
        )
        with pytest.raises(PipelineStartupError, match="'nonexistent'.*not declared"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_hitl_node_resolves_to_matching_hitl_node(self, tmp_path):
        # AC-004: hitl_node: must point at an existing HITL node with matching input_id
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "gate": _hitl_node_pair(input_id="approval", type_="choice"),
                },
                inputs={
                    "approval": {
                        "type": "choice",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "gate",
                        "choices": ["Yes", "No"],
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert config.inputs["approval"].hitl_node == "gate"

    def test_hitl_node_pointing_at_non_existent_node_rejected(self, tmp_path):
        # AC-004: hitl_node referencing a node not in the pipeline is rejected.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "x": {
                        "type": "text",
                        "label": "L",
                        "source": "hitl",
                        "hitl_node": "nonexistent_node",
                    }
                },
            ),
        )
        with pytest.raises(PipelineStartupError, match="does not match any node"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_hitl_node_pointing_at_non_hitl_node_rejected(self, tmp_path):
        # AC-004: hitl_node referencing a non-interactive script node is rejected.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "x": {
                        "type": "text",
                        "label": "L",
                        "source": "hitl",
                        "hitl_node": "step",
                    }
                },
            ),
        )
        with pytest.raises(PipelineStartupError, match="does not have.*interactive: true"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_hitl_node_collision_rejected(self, tmp_path):
        # AC-005: two inputs declarations claiming the same hitl_node are rejected.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "gate": _hitl_node_pair(input_id="approval", type_="choice"),
                },
                inputs={
                    "approval": {
                        "type": "choice",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "gate",
                        "choices": ["Yes", "No"],
                    },
                    "also_approval": {
                        "type": "text",
                        "label": "Also approve?",
                        "source": "hitl",
                        "hitl_node": "gate",
                    },
                },
            ),
        )
        with pytest.raises(PipelineStartupError, match="already claimed"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_external_input_declared_and_reference_resolved(self, tmp_path):
        # AC-008 scenario: external input declared and reference resolved.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"env": "${pipeline.environment}"},
                    }
                },
                inputs={
                    "environment": {
                        "type": "text",
                        "label": "Deployment environment",
                        "source": "external",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert "environment" in config.inputs

    def test_hitl_input_with_matching_node(self, tmp_path):
        # AC-008 scenario: hitl input declared with matching node.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "review": _hitl_node_pair(input_id="review_decision", type_="text"),
                },
                inputs={
                    "review_decision": {
                        "type": "text",
                        "label": "Provide review decision",
                        "source": "hitl",
                        "hitl_node": "review",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert config.inputs["review_decision"].hitl_node == "review"


class TestScanInputDescriptors:
    """AC-006: HITL inputs downstream of fan_out carry dynamic: true (REQ-PIPELINE-035)."""

    def test_external_input_not_dynamic(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "run_env": {
                        "type": "text",
                        "label": "Env",
                        "source": "external",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        descriptors = scan_input_descriptors(config)
        assert len(descriptors) == 1
        assert descriptors[0].input_id == "run_env"
        assert descriptors[0].dynamic is False
        assert descriptors[0].source == "external"

    def test_hitl_input_not_downstream_of_fan_out_not_dynamic(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "gate": _hitl_node_pair(input_id="approval", type_="choice"),
                },
                inputs={
                    "approval": {
                        "type": "choice",
                        "label": "Approve?",
                        "source": "hitl",
                        "hitl_node": "gate",
                        "choices": ["Yes", "No"],
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        descriptors = scan_input_descriptors(config)
        assert len(descriptors) == 1
        assert descriptors[0].input_id == "approval"
        assert descriptors[0].dynamic is False

    def test_hitl_input_downstream_of_fan_out_is_dynamic(self, tmp_path):
        # AC-006: HITL input whose hitl_node is transitively downstream of fan_out.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "begin": {"type": "start", "run_lane": "main"},
                    "regions": {
                        "type": "fan-out",
                        "items": ["us", "eu"],
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "review": _hitl_node_pair(
                        input_id="region_review",
                        label="Review region",
                        type_="text",
                        from_ref="regions.output",
                    ),
                },
                inputs={
                    "region_review": {
                        "type": "text",
                        "label": "Review region",
                        "source": "hitl",
                        "hitl_node": "review",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        descriptors = scan_input_descriptors(config)
        assert len(descriptors) == 1
        assert descriptors[0].dynamic is True

    def test_no_inputs_returns_empty_list(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert scan_input_descriptors(config) == []

    def test_descriptor_includes_choices_and_default(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                inputs={
                    "tier": {
                        "type": "choice",
                        "label": "Deployment tier",
                        "source": "external",
                        "choices": ["staging", "prod"],
                        "default": "staging",
                    }
                },
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        descriptors = scan_input_descriptors(config)
        assert len(descriptors) == 1
        d = descriptors[0]
        assert d.choices == ["staging", "prod"]
        assert d.default == "staging"


class TestPipelineInputsRuntime:
    """AC-002, AC-009: runtime variable merging and trigger-time validation."""

    def test_default_used_when_trigger_omits_key(self, tmp_path):
        # AC-002, AC-008: default: declared and trigger omits key → default is used.
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"env": "${pipeline.environment}"},
                    }
                },
                inputs={
                    "environment": {
                        "type": "text",
                        "label": "Env",
                        "source": "external",
                        "default": "staging",
                    }
                },
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-035-defaults")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "pipe-035-defaults",
                pipeline_path,
                tmp_path,
                store,
                initial_inputs=None,
            )

        variables = _query_run_variables(tmp_path / "state.db", "pipe-035-defaults")
        assert variables.get("nodes.step.input.env") == "staging"

    def test_trigger_supplied_value_overrides_default(self, tmp_path):
        # AC-002: trigger-supplied value overrides declared default.
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"env": "${pipeline.environment}"},
                    }
                },
                inputs={
                    "environment": {
                        "type": "text",
                        "label": "Env",
                        "source": "external",
                        "default": "staging",
                    }
                },
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-035-override")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "pipe-035-override",
                pipeline_path,
                tmp_path,
                store,
                initial_inputs={"environment": "production"},
            )

        variables = _query_run_variables(tmp_path / "state.db", "pipe-035-override")
        assert variables.get("nodes.step.input.env") == "production"

    def test_inputs_and_variables_both_accessible_via_pipeline_scope(self, tmp_path):
        # AC-002: inputs and variables are both available as ${pipeline.*}.
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_inputs(
                nodes={
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {
                            "from_var": "${pipeline.static_val}",
                            "from_input": "${pipeline.run_env}",
                        },
                    }
                },
                inputs={
                    "run_env": {
                        "type": "text",
                        "label": "Env",
                        "source": "external",
                    }
                },
                variables={"static_val": "constant"},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-035-mixed")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "pipe-035-mixed",
                pipeline_path,
                tmp_path,
                store,
                initial_inputs={"run_env": "dev"},
            )

        variables = _query_run_variables(tmp_path / "state.db", "pipe-035-mixed")
        assert variables.get("nodes.step.input.from_var") == "constant"
        assert variables.get("nodes.step.input.from_input") == "dev"


# ---------------------------------------------------------------------------
# REQ-UI-063: Pipeline-level context: declaration block
# ---------------------------------------------------------------------------


def _pipeline_with_context(nodes: dict, context: dict, inputs: dict | None = None) -> dict:
    """Build a minimal pipeline dict with a top-level ``context:`` block."""
    cfg: dict = {"id": "test-pipeline", "nodes": nodes, "context": context}
    if inputs:
        cfg["inputs"] = inputs
    return {"pipeline": cfg}


class TestPipelineContextParsing:
    """AC-003: Pipeline YAML schema accepts a declared context: block."""

    def test_context_block_parsed(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_context(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                context={"branch": "relevant"},
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert config.context_fields == {"branch": "relevant"}

    def test_all_four_declarable_fields_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_context(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                context={
                    "cwd": "relevant",
                    "branch": "relevant",
                    "worktree": "relevant",
                    "repo_root": "relevant",
                },
            ),
        )
        config = load_pipeline_config(pipeline_path)
        assert set(config.context_fields) == {"cwd", "branch", "worktree", "repo_root"}

    def test_no_context_block_yields_empty_dict(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        config = load_pipeline_config(pipeline_path)
        assert config.context_fields == {}

    def test_unknown_field_name_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_context(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                context={"exec_cwd": "relevant"},
            ),
        )
        with pytest.raises(PipelineStartupError, match="must be one of"):
            load_pipeline_config(pipeline_path)

    def test_invalid_mode_value_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_context(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                context={"branch": "required"},
            ),
        )
        with pytest.raises(PipelineStartupError, match="must be one of"):
            load_pipeline_config(pipeline_path)

    def test_context_block_must_be_a_mapping(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_context(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                context=["branch"],
            ),
        )
        with pytest.raises(PipelineStartupError, match="must be a mapping"):
            load_pipeline_config(pipeline_path)

    def test_collision_with_inputs_key_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _pipeline_with_context(
                nodes={"step": {"type": "script", "script": "echo ok"}},
                context={"branch": "relevant"},
                inputs={"branch": {"type": "text", "label": "L", "source": "external"}},
            ),
        )
        with pytest.raises(PipelineStartupError, match="collides"):
            load_pipeline_config(pipeline_path)


class TestPipelineContextRuntime:
    """AC-002, AC-004: declared context fields seed ${pipeline.<field>} at run time."""

    def _pipeline_path(self, tmp_path):
        return _write_pipeline(
            tmp_path,
            _pipeline_with_context(
                nodes={
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"branch_value": "${pipeline.branch}"},
                    }
                },
                context={"branch": "relevant"},
            ),
        )

    def test_defaults_to_empty_string_with_no_invocation_context(self, tmp_path):
        pipeline_path = self._pipeline_path(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                tmp_path,
                store,
                initial_inputs=None,
            )

        variables = _query_run_variables(tmp_path / "state.db", "test-pipeline")
        assert variables.get("nodes.step.input.branch_value") == ""

    def test_seeded_from_terminal_ambient_invocation_context(self, tmp_path):
        """Simulates a terminal-triggered (`ai`) run: the server already resolved
        ambient facts into the run's persisted `invocation_context` column."""
        pipeline_path = self._pipeline_path(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("test-pipeline", "main")
        run = identity_store.create_run(
            pipeline_id="test-pipeline",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
            invocation_context=json.dumps(
                {
                    "schema_version": 1,
                    "cwd": "/w/app",
                    "branch": "feature/payments",
                    "worktree": "/w/app",
                    "repo_root": "/w/app",
                    "exec_cwd": "/w/app",
                }
            ),
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert (
            store.get_variable(run["id"], "nodes.step.input", "branch_value") == "feature/payments"
        )

    def test_seeded_from_launcher_supplied_invocation_context(self, tmp_path):
        """Simulates a UI-triggered run where the launcher form supplied a
        declared context-field value: the server resolves it through the same
        `resolve_invocation_context` path and persists the identical column
        shape as a terminal-triggered run (AC-004)."""
        pipeline_path = self._pipeline_path(tmp_path)
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")
        identity_store = _make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("test-pipeline", "main")
        run = identity_store.create_run(
            pipeline_id="test-pipeline",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
            invocation_context=json.dumps(
                {
                    "schema_version": 1,
                    "cwd": "/w/app",
                    "branch": "release/1.4",
                    "worktree": None,
                    "repo_root": None,
                    "exec_cwd": "/w/app",
                }
            ),
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert store.get_variable(run["id"], "nodes.step.input", "branch_value") == "release/1.4"


class TestValidateInputsPayload:
    """AC-009: trigger-time payload validation (REQ-PIPELINE-035)."""

    def _config_with_inputs(self, inputs_yaml: dict) -> "PipelineConfig":
        """Build a minimal PipelineConfig with declared inputs for validation tests."""
        from artalized_pipeline.engine import _parse_pipeline_inputs
        from artalized_pipeline.models import PipelineConfig

        parsed = _parse_pipeline_inputs(inputs_yaml)
        return PipelineConfig(id="test", nodes=[], inputs=parsed)

    def test_valid_payload_returns_no_errors(self):
        config = self._config_with_inputs(
            {
                "env": {"type": "text", "label": "Env", "source": "external"},
            }
        )
        errors = validate_inputs_payload(config, {"env": "staging"})
        assert errors == []

    def test_none_payload_treated_as_empty(self):
        config = self._config_with_inputs(
            {
                "env": {
                    "type": "text",
                    "label": "Env",
                    "source": "external",
                    "default": "staging",
                },
            }
        )
        errors = validate_inputs_payload(config, None)
        assert errors == []

    def test_missing_required_input_reported(self):
        config = self._config_with_inputs(
            {
                "env": {"type": "text", "label": "Env", "source": "external"},
            }
        )
        errors = validate_inputs_payload(config, {})
        assert any("required" in e and "'env'" in e for e in errors)

    def test_optional_input_with_default_not_required(self):
        config = self._config_with_inputs(
            {
                "env": {
                    "type": "text",
                    "label": "Env",
                    "source": "external",
                    "default": "staging",
                },
            }
        )
        errors = validate_inputs_payload(config, {})
        assert errors == []

    def test_unrecognised_key_reported(self):
        config = self._config_with_inputs(
            {
                "env": {"type": "text", "label": "Env", "source": "external"},
            }
        )
        errors = validate_inputs_payload(config, {"env": "ok", "unknown": "x"})
        assert any("unrecognised" in e and "'unknown'" in e for e in errors)

    def test_number_type_validation_rejects_non_numeric(self):
        config = self._config_with_inputs(
            {
                "count": {"type": "number", "label": "Count", "source": "external"},
            }
        )
        errors = validate_inputs_payload(config, {"count": "not-a-number"})
        assert any("number" in e and "'count'" in e for e in errors)

    def test_number_type_validation_accepts_numeric_string(self):
        config = self._config_with_inputs(
            {
                "count": {"type": "number", "label": "Count", "source": "external"},
            }
        )
        assert validate_inputs_payload(config, {"count": "42"}) == []
        assert validate_inputs_payload(config, {"count": "3.14"}) == []

    def test_boolean_type_validation_rejects_invalid(self):
        config = self._config_with_inputs(
            {
                "flag": {"type": "boolean", "label": "Flag", "source": "external"},
            }
        )
        errors = validate_inputs_payload(config, {"flag": "maybe"})
        assert any("boolean" in e and "'flag'" in e for e in errors)

    def test_boolean_type_validation_accepts_valid_values(self):
        config = self._config_with_inputs(
            {
                "flag": {"type": "boolean", "label": "Flag", "source": "external"},
            }
        )
        for val in ("true", "false", "1", "0", "yes", "no"):
            assert validate_inputs_payload(config, {"flag": val}) == [], val

    def test_choice_type_validation_rejects_unlisted_value(self):
        config = self._config_with_inputs(
            {
                "tier": {
                    "type": "choice",
                    "label": "Tier",
                    "source": "external",
                    "choices": ["staging", "prod"],
                },
            }
        )
        errors = validate_inputs_payload(config, {"tier": "dev"})
        assert any("choice" in e.lower() or "staging" in e for e in errors)

    def test_choice_type_validation_accepts_listed_value(self):
        config = self._config_with_inputs(
            {
                "tier": {
                    "type": "choice",
                    "label": "Tier",
                    "source": "external",
                    "choices": ["staging", "prod"],
                },
            }
        )
        assert validate_inputs_payload(config, {"tier": "staging"}) == []

    def test_empty_inputs_block_accepts_empty_payload(self):
        config = self._config_with_inputs({})
        assert validate_inputs_payload(config, {}) == []

    def test_empty_inputs_block_rejects_unexpected_keys(self):
        config = self._config_with_inputs({})
        errors = validate_inputs_payload(config, {"spurious": "value"})
        assert any("unrecognised" in e for e in errors)


class TestDemoPipelineInputsRoundTrip:
    """AC-007: demo pipeline development.yaml declares matching inputs: entries."""

    def test_development_pipeline_has_inputs_block(self):
        config = load_pipeline_config(_DEMO_PIPELINES / "development.yaml")
        assert len(config.inputs) >= 2
        assert "project_description" in config.inputs
        assert "approval_gate" in config.inputs

    def test_project_description_is_hitl_source(self):
        config = load_pipeline_config(_DEMO_PIPELINES / "development.yaml")
        entry = config.inputs["project_description"]
        assert entry.source == "hitl"
        assert entry.hitl_node == "describe"
        assert entry.type == PipelineInputType.TEXT

    def test_approval_gate_is_hitl_source_with_choices(self):
        config = load_pipeline_config(_DEMO_PIPELINES / "development.yaml")
        entry = config.inputs["approval_gate"]
        assert entry.source == "hitl"
        assert entry.hitl_node == "approve"
        assert entry.type == PipelineInputType.CHOICE
        assert entry.choices is not None and len(entry.choices) >= 2


# ---------------------------------------------------------------------------
# REQ-PIPELINE-036: Inline-prompt agent nodes
# ---------------------------------------------------------------------------


class TestInlinePromptParsing:
    """AC-001: schema accepts prompt: only, workflow: only, or both together; rejects neither-set / empty-prompt."""

    def test_agent_with_prompt_only_parses(self, tmp_path):
        raw = _minimal_pipeline(
            {"doer": {"type": "agent", "prompt": "Summarise the input in one sentence."}}
        )
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "doer")
        assert node.prompt == "Summarise the input in one sentence."
        assert node.contract is None
        assert node.skill is None

    def test_agent_with_contract_only_parses(self, tmp_path):
        # Existing contract-based form still accepted.
        _write_contract(tmp_path, "my-agent")
        raw = _minimal_pipeline({"doer": {"type": "agent", "contract": "my-agent"}})
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "doer")
        assert node.contract == "my-agent"
        assert node.prompt is None

    def test_agent_with_both_contract_and_prompt_parses(self, tmp_path):
        # Both contract: and prompt: together is the composable form: the workflow
        # skill is invoked and prompt: is passed as additional instructions.
        _write_contract(tmp_path, "my-agent")
        raw = _minimal_pipeline(
            {
                "doer": {
                    "type": "agent",
                    "contract": "my-agent",
                    "prompt": "Do something extra",
                }
            }
        )
        path = _write_yaml(tmp_path, raw)
        config = load_pipeline_config(path, workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "doer")
        assert node.contract == "my-agent"
        assert node.prompt == "Do something extra"

    def test_agent_with_neither_contract_nor_prompt_rejected(self, tmp_path):
        raw = _minimal_pipeline({"doer": {"type": "agent"}})
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError) as exc:
            load_pipeline_config(path, workspace_root=tmp_path)
        assert "neither-set" in str(exc.value)
        assert "doer" in str(exc.value)

    def test_agent_with_empty_prompt_string_rejected(self, tmp_path):
        # Empty-prompt is caught at load_pipeline_config (parse time).
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "",
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError) as exc:
            load_pipeline_config(path, workspace_root=tmp_path)
        assert "empty-prompt" in str(exc.value)
        assert "doer" in str(exc.value)

    def test_prompt_field_stored_on_parsed_node(self, tmp_path):
        inline = "Write a haiku about the input."
        raw = _minimal_pipeline({"poet": {"type": "agent", "prompt": inline}})
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "poet")
        assert node.prompt == inline


class TestInlinePromptVariableResolution:
    """AC-003: ${...} in prompt resolved with same scope rules as input: values."""

    def test_valid_pipeline_variable_in_prompt_passes_validation(self, tmp_path):
        _write_model_mapping(tmp_path)
        # Inline-prompt pipelines require a binding so ai_tool is populated for execution.
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "Translate the following into ${pipeline.target_lang}.",
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            },
            variables={"target_lang": "French"},
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        # Should not raise
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "doer")
        assert node.prompt is not None
        assert "${pipeline.target_lang}" in node.prompt

    def test_undeclared_pipeline_variable_in_prompt_rejected(self, tmp_path):
        _write_model_mapping(tmp_path)
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "Use ${pipeline.missing_key} somehow.",
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "missing_key" in str(exc.value)

    def test_nodes_reference_in_prompt_passes_validation(self, tmp_path):
        _write_model_mapping(tmp_path)
        # Inline-prompt pipelines require a binding so ai_tool is populated for execution.
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "first": {
                    "type": "script",
                    "script": "echo hello",
                    "input": {"upstream": "${nodes.begin.output}"},
                    "outputs": {"output": "stdout"},
                },
                "doer": {
                    "type": "agent",
                    "prompt": "The upstream said: ${nodes.first.output}. Summarise it.",
                    "input": {"upstream": "${nodes.first.output}"},
                },
            }
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        # Should not raise
        validate_pipeline_startup(tmp_path, pipeline_path)

    def test_unknown_node_in_prompt_rejected(self, tmp_path):
        _write_model_mapping(tmp_path)
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "The upstream said: ${nodes.ghost.output}. Reply.",
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(tmp_path, pipeline_path)
        assert "ghost" in str(exc.value)

    def test_prompt_variable_resolved_at_runtime(self, tmp_path):
        """${...} inside prompt is resolved to the runtime value before execution."""
        _write_model_mapping(tmp_path)
        # Inline-prompt pipelines require a binding so ai_tool is populated for execution.
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "Translate into ${pipeline.target_lang}.",
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            },
            variables={"target_lang": "Spanish"},
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")

        captured_nodes: list = []

        def _fake_execute_node(node, *args, **kwargs):
            captured_nodes.append(node)
            return ("ok", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=_fake_execute_node):
            run_pipeline("test-pipeline", pipeline_path, tmp_path, store)

        doer_executions = [n for n in captured_nodes if n.id == "doer"]
        assert len(doer_executions) == 1
        # Prompt should have been resolved before passing to execute_node.
        assert doer_executions[0].prompt == "Translate into Spanish."


class TestInlinePromptOutputSchema:
    """AC-004: typed outputs: schema enforced identically on inline-prompt agents."""

    def test_inline_prompt_agent_with_outputs_schema_passes_validation(self, tmp_path):
        _write_model_mapping(tmp_path)
        # Inline-prompt pipelines require a binding so ai_tool is populated for execution.
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "Extract the sentiment.",
                    "outputs": {
                        "sentiment": {"type": "string"},
                        "score": {"type": "number"},
                    },
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "doer")
        assert "sentiment" in node.output_schema
        assert "score" in node.output_schema

    def test_inline_prompt_agent_output_schema_enforced_at_runtime(self, tmp_path):
        """Inline-prompt agent write_output calls are validated on node exit."""
        from artalized_pipeline.output_schema import OutputValidationError

        _write_model_mapping(tmp_path)
        # Inline-prompt pipelines require a binding so ai_tool is populated for execution.
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "Extract the sentiment.",
                    "outputs": {
                        "sentiment": {"type": "string", "required": True},
                    },
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        store = _make_store(tmp_path)
        _register(store, "test-pipeline")

        # Simulate agent output without the required 'sentiment' key
        incomplete_output = json.dumps({"write_output": {}})

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=lambda *a, **k: (incomplete_output, None),
        ):
            with pytest.raises(OutputValidationError):
                run_pipeline("test-pipeline", pipeline_path, tmp_path, store)

    def test_contract_prompt_combined_node_with_outputs_raises_error(self, tmp_path):
        """Contract+prompt combined nodes must not declare inline outputs: (bug-008)."""
        raw = _minimal_pipeline(
            {
                "doer": {
                    "type": "agent",
                    "contract": "some-skill",
                    "prompt": "Additional instruction.",
                    "outputs": {
                        "result": {"type": "string"},
                    },
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        with pytest.raises((ValueError, Exception), match="cannot be declared"):
            load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)


class TestInlinePromptInteractive:
    """AC-005: interactive: true composes with inline-prompt agents."""

    def test_inline_prompt_agent_interactive_true_passes_validation(self, tmp_path):
        _write_model_mapping(tmp_path)
        # Inline-prompt pipelines require a binding so ai_tool is populated for execution.
        _write_binding(tmp_path, "test-pipeline", "default", resolve={})
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "asker": {
                    "type": "agent",
                    "prompt": "Ask the human what they want to do today.",
                    "interactive": True,
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        # Should not raise
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "asker")
        assert node.interactive is True
        assert node.prompt == "Ask the human what they want to do today."

    def test_inline_prompt_agent_interactive_false_default(self, tmp_path):
        raw = _minimal_pipeline({"doer": {"type": "agent", "prompt": "Do something quietly."}})
        config = load_pipeline_config(_write_yaml(tmp_path, raw), workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "doer")
        assert node.interactive is False


class TestInlinePromptDemoPipeline:
    """AC-006: at least one demo pipeline includes an inline-prompt agent node."""

    def test_demo_inline_prompt_pipeline_exists(self):
        """A demo pipeline with a prompt: agent node must be present."""
        found = False
        for yaml_path in _DEMO_PIPELINES.glob("*.yaml"):
            try:
                config = load_pipeline_config(yaml_path)
            except Exception:
                continue
            for node in config.nodes:
                if node.type == NodeType.AGENT and node.prompt is not None:
                    found = True
                    break
            if found:
                break
        assert found, (
            "No demo pipeline under demo/pipelines/ contains a type: agent node "
            "with a prompt: field (AC-006 requires at least one)"
        )

    def test_demo_inline_prompt_pipeline_references_upstream_via_expression(self):
        """The inline-prompt demo node must reference upstream values via ${...}."""
        for yaml_path in _DEMO_PIPELINES.glob("*.yaml"):
            try:
                config = load_pipeline_config(yaml_path)
            except Exception:
                continue
            for node in config.nodes:
                if node.type == NodeType.AGENT and node.prompt is not None:
                    if "${" in node.prompt:
                        return  # Found a matching node
        pytest.fail(
            "No inline-prompt agent node found with ${...} expression in prompt "
            "(AC-006 requires referencing upstream values)"
        )


class TestInlinePromptNoBindingRequired:
    """Inline-prompt-only pipelines load the binding for ai_tool but skip contract resolution."""

    def test_inline_prompt_pipeline_validates_without_explicit_contract(self, tmp_path):
        """Inline-prompt agent has no contract — binding needed for ai_tool, not for resolve."""
        _write_model_mapping(tmp_path)
        # Write a binding with empty resolve (ai_tool only — no contracts needed)
        _write_binding(tmp_path, "test-pipeline", "default", resolve={}, ai_tool="claude")
        raw = _minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "doer": {
                    "type": "agent",
                    "prompt": "Analyse the input and provide a summary.",
                    "input": {"upstream": "${nodes.begin.output}"},
                },
            }
        )
        pipeline_path = _write_yaml(tmp_path, raw)
        # Should not raise — no contract to resolve means no binding resolve entry needed,
        # but ai_tool must be populated from the binding so the agent can execute.
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        node = next(n for n in config.nodes if n.id == "doer")
        assert node.prompt == "Analyse the input and provide a summary."
        assert config.ai_tool == "claude"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-055: Pipeline configuration file with invocation-time overrides
# ---------------------------------------------------------------------------


def _write_config_file(root: Path, settings: dict) -> Path:
    """Write a sibling ``pipeline.config.json`` next to ``root/pipeline.yaml``."""
    config_path = root / "pipeline.config.json"
    config_path.write_text(json.dumps(settings))
    return config_path


class TestPipelineConfigFileParsing:
    """AC-001: dedicated configuration file declaring scalar settings."""

    def test_no_config_file_yields_empty_declared_config(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        config = load_pipeline_config(pipeline_path)
        assert config.declared_config == {}

    def test_config_file_parsed_with_scalar_types(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        _write_config_file(
            tmp_path,
            {"strategy": "worktree", "retry_budget": 3, "verbose": True},
        )

        config = load_pipeline_config(pipeline_path)

        assert config.declared_config["strategy"].value == "worktree"
        assert config.declared_config["strategy"].type == ConfigValueType.STRING
        assert config.declared_config["retry_budget"].value == "3"
        assert config.declared_config["retry_budget"].type == ConfigValueType.NUMBER
        assert config.declared_config["verbose"].value == "True"
        assert config.declared_config["verbose"].type == ConfigValueType.BOOLEAN

    def test_config_file_not_a_mapping_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        (tmp_path / "pipeline.config.json").write_text(json.dumps(["not", "a", "mapping"]))

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)
        assert "mapping" in str(exc_info.value).lower()

    def test_config_file_non_scalar_value_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        _write_config_file(tmp_path, {"strategy": {"nested": "not-scalar"}})

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)
        assert "scalar" in str(exc_info.value).lower()
        assert "strategy" in str(exc_info.value)

    def test_config_file_list_of_scalars_is_a_string_setting_in_the_upstream_rendering(
        self, tmp_path
    ):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        _write_config_file(tmp_path, {"strategy": ["a", "b"], "empty": []})

        config = load_pipeline_config(pipeline_path)

        assert config.declared_config["strategy"].value == "a, b"
        assert config.declared_config["strategy"].type == ConfigValueType.STRING
        assert config.declared_config["empty"].value == ""

    def test_config_file_list_holding_a_non_scalar_is_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        _write_config_file(tmp_path, {"strategy": ["a", {"b": 1}]})

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)
        assert "list of scalars" in str(exc_info.value)

    def test_config_file_empty_mapping_yields_empty_declared_config(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        (tmp_path / "pipeline.config.json").write_text("{}")

        config = load_pipeline_config(pipeline_path)
        assert config.declared_config == {}

    def test_config_file_malformed_json_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        (tmp_path / "pipeline.config.json").write_text('{"strategy": [unclosed')

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)
        assert "json" in str(exc_info.value).lower()

    def test_config_file_duplicate_key_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        (tmp_path / "pipeline.config.json").write_text('{"strategy": "a", "strategy": "b"}')

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)
        assert "duplicate" in str(exc_info.value).lower()


class TestConfigScopeRegistrationValidation:
    """AC-004: an undeclared ${config.<setting_id>} reference rejects registration."""

    def test_valid_config_scope_reference_accepted(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"strategy": "${config.strategy}"},
                    }
                }
            ),
        )
        _write_config_file(tmp_path, {"strategy": "worktree"})

        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert config is not None

    def test_undeclared_config_reference_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"strategy": "${config.strategy}"},
                    }
                }
            ),
        )
        # No sibling pipeline.config.json at all — 'strategy' is undeclared.
        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        message = str(exc_info.value)
        assert "config.strategy" in message
        assert "step" in message

    def test_undeclared_config_reference_names_consuming_node(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "worker": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"budget": "${config.retry_budget}"},
                    }
                }
            ),
        )
        _write_config_file(tmp_path, {"strategy": "worktree"})

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)
        message = str(exc_info.value)
        assert "worker" in message
        assert "retry_budget" in message

    def test_config_scope_missing_key_name_rejected(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"val": "${config.}"},
                    }
                }
            ),
        )
        _write_config_file(tmp_path, {"strategy": "worktree"})

        with pytest.raises(PipelineStartupError):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestConfigRuntimeResolution:
    """AC-002: trigger-time config overrides resolve via ${config.<setting_id>}."""

    def test_default_used_when_no_override_supplied(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"strategy": "${config.strategy}"},
                    }
                }
            ),
        )
        _write_config_file(tmp_path, {"strategy": "lightweight"})
        store = _make_store(tmp_path)
        _register(store, "pipe-055-default")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline("pipe-055-default", pipeline_path, tmp_path, store)

        variables = _query_run_variables(tmp_path / "state.db", "pipe-055-default")
        assert variables.get("nodes.step.input.strategy") == "lightweight"

    def test_trigger_override_replaces_default_for_run_only(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"strategy": "${config.strategy}"},
                    }
                }
            ),
        )
        _write_config_file(tmp_path, {"strategy": "lightweight"})
        store = _make_store(tmp_path)
        _register(store, "pipe-055-override")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "pipe-055-override",
                pipeline_path,
                tmp_path,
                store,
                config_overrides={"strategy": "worktree"},
            )

        variables = _query_run_variables(tmp_path / "state.db", "pipe-055-override")
        assert variables.get("nodes.step.input.strategy") == "worktree"

    def test_override_does_not_leak_into_a_second_run_without_it(self, tmp_path):
        # AC-002: the override replaces the default "for that run only" — a
        # later run against the same declared file, given no override, must
        # still see the file default.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"strategy": "${config.strategy}"},
                    }
                }
            ),
        )
        _write_config_file(tmp_path, {"strategy": "lightweight"})
        store = _make_store(tmp_path)
        _register(store, "pipe-055-run-a")
        _register(store, "pipe-055-run-b")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline(
                "pipe-055-run-a",
                pipeline_path,
                tmp_path,
                store,
                config_overrides={"strategy": "worktree"},
            )
            run_pipeline("pipe-055-run-b", pipeline_path, tmp_path, store)

        run_a_vars = _query_run_variables(tmp_path / "state.db", "pipe-055-run-a")
        run_b_vars = _query_run_variables(tmp_path / "state.db", "pipe-055-run-b")
        assert run_a_vars.get("nodes.step.input.strategy") == "worktree"
        assert run_b_vars.get("nodes.step.input.strategy") == "lightweight"

    def test_config_and_pipeline_scopes_are_distinct_namespaces(self, tmp_path):
        # AC (open question): `config` is a separate scope from `pipeline`
        # (variables/inputs) — the same key name in both resolves independently.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {
                            "from_config": "${config.strategy}",
                            "from_pipeline": "${pipeline.strategy}",
                        },
                    }
                },
                variables={"strategy": "from-variables-block"},
            ),
        )
        _write_config_file(tmp_path, {"strategy": "from-config-file"})
        store = _make_store(tmp_path)
        _register(store, "pipe-055-distinct")

        with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
            run_pipeline("pipe-055-distinct", pipeline_path, tmp_path, store)

        variables = _query_run_variables(tmp_path / "state.db", "pipe-055-distinct")
        assert variables.get("nodes.step.input.from_config") == "from-config-file"
        assert variables.get("nodes.step.input.from_pipeline") == "from-variables-block"


class TestValidateConfigPayload:
    """AC-003: trigger-time config overrides payload validation."""

    def _config_with_settings(self, settings: dict) -> "PipelineConfig":
        """Build a minimal PipelineConfig with declared config settings for validation tests."""
        from artalized_pipeline.models import ConfigSettingDeclaration, PipelineConfig

        declared = {}
        for key, value in settings.items():
            if isinstance(value, bool):
                setting_type = ConfigValueType.BOOLEAN
            elif isinstance(value, (int, float)):
                setting_type = ConfigValueType.NUMBER
            else:
                setting_type = ConfigValueType.STRING
            declared[key] = ConfigSettingDeclaration(value=str(value), type=setting_type)
        return PipelineConfig(id="test", nodes=[], declared_config=declared)

    def test_valid_payload_returns_no_errors(self):
        config = self._config_with_settings({"strategy": "lightweight"})
        errors = validate_config_payload(config, {"strategy": "worktree"})
        assert errors == []

    def test_none_payload_treated_as_empty(self):
        config = self._config_with_settings({"strategy": "lightweight"})
        assert validate_config_payload(config, None) == []

    def test_empty_declared_config_accepts_empty_payload(self):
        config = self._config_with_settings({})
        assert validate_config_payload(config, {}) == []

    def test_unrecognised_override_key_reported(self):
        config = self._config_with_settings({"strategy": "lightweight"})
        errors = validate_config_payload(config, {"unknown": "x"})
        assert any("unrecognised" in e and "'unknown'" in e for e in errors)

    def test_number_type_validation_rejects_non_numeric(self):
        config = self._config_with_settings({"retry_budget": 3})
        errors = validate_config_payload(config, {"retry_budget": "not-a-number"})
        assert any("number" in e and "'retry_budget'" in e for e in errors)

    def test_number_type_validation_accepts_numeric_string(self):
        config = self._config_with_settings({"retry_budget": 3})
        assert validate_config_payload(config, {"retry_budget": "5"}) == []

    def test_boolean_type_validation_rejects_invalid(self):
        config = self._config_with_settings({"verbose": True})
        errors = validate_config_payload(config, {"verbose": "maybe"})
        assert any("boolean" in e and "'verbose'" in e for e in errors)

    def test_boolean_type_validation_accepts_valid_values(self):
        config = self._config_with_settings({"verbose": True})
        for val in ("true", "false", "1", "0", "yes", "no"):
            assert validate_config_payload(config, {"verbose": val}) == [], val

    def test_string_type_accepts_any_value(self):
        config = self._config_with_settings({"strategy": "lightweight"})
        assert validate_config_payload(config, {"strategy": "anything-goes"}) == []


class TestConfigOverridesRejectedBeforeScheduling:
    """AC-003: invalid config overrides are rejected before any node is scheduled."""

    def test_unrecognised_override_key_raises_before_execution(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        _write_config_file(tmp_path, {"strategy": "lightweight"})
        store = _make_store(tmp_path)
        _register(store, "pipe-055-bad-key")

        with (
            patch(
                "artalized_pipeline.engine.execute_node", return_value=("ok", None)
            ) as mock_execute,
            pytest.raises(PipelineStartupError) as exc_info,
        ):
            run_pipeline(
                "pipe-055-bad-key",
                pipeline_path,
                tmp_path,
                store,
                config_overrides={"unknown_setting": "x"},
            )
        assert "unrecognised" in str(exc_info.value).lower()
        mock_execute.assert_not_called()

    def test_type_mismatched_override_raises_before_execution(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )
        _write_config_file(tmp_path, {"retry_budget": 3})
        store = _make_store(tmp_path)
        _register(store, "pipe-055-bad-type")

        with (
            patch(
                "artalized_pipeline.engine.execute_node", return_value=("ok", None)
            ) as mock_execute,
            pytest.raises(PipelineStartupError) as exc_info,
        ):
            run_pipeline(
                "pipe-055-bad-type",
                pipeline_path,
                tmp_path,
                store,
                config_overrides={"retry_budget": "not-a-number"},
            )
        assert "number" in str(exc_info.value).lower()
        mock_execute.assert_not_called()


# ---------------------------------------------------------------------------
# REQ-PLATFORM-030: Autonomous Pipeline Monitor -- pending-patch dispatch hook
# ---------------------------------------------------------------------------


def _server_triggered_run(tmp_path: Path, pipeline_id: str) -> tuple[IdentityStore, dict]:
    identity_store = _make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return identity_store, run


def _insert_pending_node_patch(
    identity_store: IdentityStore, run_id: str, node_id: str, patch: dict
) -> None:
    with identity_store._connect() as conn:
        conn.execute(
            "INSERT INTO pending_node_patches "
            "(run_id, node_id, patch, monitor_run_id, confidence, rationale, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                run_id,
                node_id,
                json.dumps(patch),
                "monitor-run-1",
                0.95,
                "model underperforming",
                "2026-01-01T00:00:00.000000Z",
            ),
        )


class TestMonitorPendingNodePatch:
    """AC-005: a queued Autonomous Pipeline Monitor patch is applied
    immediately before a not-yet-started target node is dispatched."""

    def test_pending_patch_overrides_model_and_additional_context(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "target": {
                        "type": "agent",
                        "prompt": "do the task",
                        "model": "haiku",
                        "additional_context": "original instructions",
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-monitor-patch")
        identity_store, run = _server_triggered_run(tmp_path, "pipe-monitor-patch")
        _insert_pending_node_patch(
            identity_store,
            run["id"],
            "target",
            {"model": "opus", "additional_context": "patched instructions"},
        )

        seen_nodes = []

        def side_effect(node, *args, **kwargs):
            seen_nodes.append(node)
            return ("ok", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            run_pipeline(
                "pipe-monitor-patch",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert len(seen_nodes) == 1
        assert seen_nodes[0].model == "opus"
        assert seen_nodes[0].additional_context == "patched instructions"
        # The row is consumed -- a later re-execution never re-applies it.
        assert identity_store.get_pending_node_patch(run["id"], "target") is None

    def test_no_pending_patch_is_a_no_op(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "target": {"type": "agent", "prompt": "do the task", "model": "haiku"},
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-monitor-no-patch")
        identity_store, run = _server_triggered_run(tmp_path, "pipe-monitor-no-patch")

        seen_nodes = []

        def side_effect(node, *args, **kwargs):
            seen_nodes.append(node)
            return ("ok", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            run_pipeline(
                "pipe-monitor-no-patch",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert seen_nodes[0].model == "haiku"

    def test_patch_drops_disallowed_fields(self, tmp_path):
        """A patch attempting to carry a field outside the `model`/
        `additional_context` allowlist has that field silently dropped --
        only the two allowlisted keys are ever merged onto the executed node."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "target": {"type": "agent", "prompt": "do the task", "model": "haiku"},
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-monitor-disallowed")
        identity_store, run = _server_triggered_run(tmp_path, "pipe-monitor-disallowed")
        _insert_pending_node_patch(
            identity_store,
            run["id"],
            "target",
            {"model": "opus", "contract": "hijacked"},
        )

        seen_nodes = []

        def side_effect(node, *args, **kwargs):
            seen_nodes.append(node)
            return ("ok", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            run_pipeline(
                "pipe-monitor-disallowed",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert seen_nodes[0].model == "opus"
        assert seen_nodes[0].contract is None

    def test_patch_targets_only_its_own_node(self, tmp_path):
        """A pending patch queued for one node never leaks onto a sibling."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "first": {"type": "agent", "prompt": "do the task", "model": "haiku"},
                    "second": {
                        "type": "agent",
                        "prompt": "do the task",
                        "model": "haiku",
                        "input": {"upstream_output": "${nodes.first.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-monitor-scoped")
        identity_store, run = _server_triggered_run(tmp_path, "pipe-monitor-scoped")
        _insert_pending_node_patch(
            identity_store,
            run["id"],
            "second",
            {"model": "opus"},
        )

        seen_nodes = {}

        def side_effect(node, *args, **kwargs):
            seen_nodes[node.id] = node
            return ("ok", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            run_pipeline(
                "pipe-monitor-scoped",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert seen_nodes["first"].model == "haiku"
        assert seen_nodes["second"].model == "opus"

    def test_pending_patch_applies_to_fan_out_branch_interior_agent_node(self, tmp_path):
        """bug-001: a patch queued for a node inside a fan-out branch must not
        be silently dropped. `_execute_branch_node` -- the second call site
        that dispatches `script`/`agent` nodes, used for
        fan-out interior nodes (REQ-PIPELINE-062) -- must consult the same
        pending-patch hook the top-level dispatch loop uses, keyed by the
        branch-qualified storage key (`<fanout>.branches.<index>.nodes.<inner>`)."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["alpha", "beta"],
                    },
                    "review": {
                        "type": "agent",
                        "prompt": "do the task",
                        "model": "haiku",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-monitor-branch-patch")
        identity_store, run = _server_triggered_run(tmp_path, "pipe-monitor-branch-patch")
        # Only branch 0's interior "review" instance is patched -- branch 1
        # must be unaffected (mirrors test_patch_targets_only_its_own_node's
        # sibling-isolation assertion, scoped to branch-qualified keys).
        _insert_pending_node_patch(
            identity_store,
            run["id"],
            "regions.branches.0.nodes.review",
            {"model": "opus"},
        )

        seen_nodes: list[PipelineNode] = []

        def side_effect(node, *args, **kwargs):
            seen_nodes.append(node)
            return ("ok", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            run_pipeline(
                "pipe-monitor-branch-patch",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        assert len(seen_nodes) == 2
        # Branches run concurrently, so start order is not fixed: exactly the one
        # patched branch sees the patch and its sibling keeps the declared model.
        assert sorted(node.model for node in seen_nodes) == ["haiku", "opus"]
        # The row is consumed -- a later re-execution never re-applies it.
        assert (
            identity_store.get_pending_node_patch(run["id"], "regions.branches.0.nodes.review")
            is None
        )
