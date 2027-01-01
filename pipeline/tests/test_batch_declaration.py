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

"""REQ-PIPELINE-131 AC-001: an agent node can declare ``batch: true``.

The parser reads the field as a strict boolean; which nodes may carry it is
decided by startup validation, which refuses every declaration the node could
not run at the batch rate.
"""

from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)


def _load(tmp_path: Path, **extra: object):
    node = {
        "type": "agent",
        "prompt": "go",
        "outputs": {"answer": {"type": "string"}},
        "single_shot": True,
        **extra,
    }
    path = h.write_yaml(tmp_path, h.minimal_pipeline({"ask": node}))
    return load_pipeline_config(path, workspace_root=tmp_path)


def test_batch_true_parses_onto_the_node(tmp_path: Path) -> None:
    assert _load(tmp_path, batch=True).nodes[0].batch is True


def test_batch_defaults_to_false(tmp_path: Path) -> None:
    assert _load(tmp_path).nodes[0].batch is False


@pytest.mark.parametrize("value", ["yes", 1, None])
def test_non_boolean_batch_is_refused_naming_the_node(tmp_path: Path, value: object) -> None:
    with pytest.raises(PipelineStartupError, match="node 'ask': 'batch' must be a boolean"):
        _load(tmp_path, batch=value)


_CREDENTIAL_VARIABLES = ("ARTALIZED_MESSAGES_API_KEY", "ANTHROPIC_API_KEY")


def _batch_agent(**extra: object) -> dict:
    return {
        "type": "agent",
        "prompt": "translate",
        "outputs": {"answer": {"type": "string"}},
        "single_shot": True,
        "batch": True,
        **extra,
    }


def _startup(tmp_path: Path, nodes: dict, ai_tool: str = "claude"):
    h.write_contract(tmp_path, "gate")
    h.write_default_binding(tmp_path, {"gate": "gate-skill"}, ai_tool=ai_tool)
    environment = (
        {}
        if ai_tool == "claude"
        else {"agent_environment": "ambient", "agent_environment_reason": "test double"}
    )
    path = h.write_yaml(tmp_path, h.minimal_pipeline(nodes, **environment))
    return validate_pipeline_startup(tmp_path, path)


def _with_credential(monkeypatch: pytest.MonkeyPatch, present: bool) -> None:
    for variable in _CREDENTIAL_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    if present:
        monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "key")


_SEQUENTIAL_FAN_OUT = {
    "fan": {"type": "fan-out", "items": ["a", "b"], "concurrency": "sequential"},
    "ask": _batch_agent(input={"item": "${nodes.fan.output}"}),
    "join": {"type": "merge", "input": {"answer": "${nodes.ask.answer}"}},
}
_NESTED_SEQUENTIAL_FAN_OUT = {
    "outer": {"type": "fan-out", "items": ["a", "b"], "concurrency": "sequential"},
    "inner": {
        "type": "fan-out",
        "items": ["x", "y"],
        "input": {"upstream": "${nodes.outer.output}"},
    },
    "ask": _batch_agent(input={"item": "${nodes.inner.output}"}),
    "inner_join": {"type": "merge", "input": {"answer": "${nodes.ask.answer}"}},
    "outer_join": {"type": "merge", "input": {"answers": "${nodes.inner_join.output}"}},
}
_RETRIED_IN_A_BRANCH = {
    "fan": {"type": "fan-out", "items": ["a", "b"]},
    "ask": _batch_agent(input={"item": "${nodes.fan.output}"}),
    "check": {
        "type": "script",
        "script": "check.sh",
        "input": {"answer": "${nodes.ask.answer}"},
        "outputs": {"verdict": {"type": "string"}},
        "retry": {"max_attempts": 1, "from": "ask", "when": "nodes.check.verdict == 'retry'"},
    },
    "join": {"type": "merge", "input": {"verdict": "${nodes.check.verdict}"}},
}


@pytest.mark.parametrize(
    ("nodes", "ai_tool", "credential", "reason"),
    [
        (
            {
                "pick": {
                    "type": "agent_router",
                    "contract": "gate",
                    "additional_context": "x",
                    "batch": True,
                }
            },
            "claude",
            True,
            "only valid on an 'agent' node",
        ),
        (
            {"ask": _batch_agent(single_shot=False)},
            "claude",
            True,
            "requires 'single_shot: true'",
        ),
        ({"ask": _batch_agent(tools=["Read"])}, "claude", True, "'tools'"),
        (_SEQUENTIAL_FAN_OUT, "claude", True, "'concurrency: sequential' fan-out 'fan'"),
        (_NESTED_SEQUENTIAL_FAN_OUT, "claude", True, "'concurrency: sequential' fan-out 'outer'"),
        (_RETRIED_IN_A_BRANCH, "claude", True, "retry of node 'check'"),
        ({"ask": _batch_agent()}, "claude", False, "ARTALIZED_MESSAGES_API_KEY"),
        ({"ask": _batch_agent()}, "batch-cli-double", True, "does not re-route single-shot nodes"),
    ],
    ids=[
        "logic-node",
        "not-single-shot",
        "tools",
        "sequential-fan-out",
        "nested-in-sequential-fan-out",
        "retried",
        "no-credential",
        "non-rerouting-binding",
    ],
)
def test_invalid_batch_declaration_is_refused_naming_node_and_reason(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    nodes: dict,
    ai_tool: str,
    credential: bool,
    reason: str,
) -> None:
    _with_credential(monkeypatch, credential)
    with h.register_cli_double("batch-cli-double"):
        with pytest.raises(PipelineStartupError) as refusal:
            _startup(tmp_path, nodes, ai_tool)
    message = str(refusal.value)
    batch_node = "pick" if "pick" in nodes else "ask"
    assert f"node '{batch_node}': 'batch: true'" in message
    assert reason in message


def test_batch_node_is_accepted_with_a_credential_and_under_the_mock_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _with_credential(monkeypatch, True)
    assert _startup(tmp_path, {"ask": _batch_agent()}).nodes[0].batch is True
    _with_credential(monkeypatch, False)
    mock_workspace = tmp_path / "mock"
    mock_workspace.mkdir()
    assert _startup(mock_workspace, {"ask": _batch_agent()}, "artalized-mock-agent").nodes[0].batch


@pytest.mark.parametrize(
    ("max_attempts", "ai_tool"),
    [
        (0, "claude"),
        ({"setting": "orchestrator.max_iterations"}, "claude"),
        (1, "artalized-mock-agent"),
    ],
    ids=["no-attempts", "setting-without-attempts", "no-batch-job-submitted"],
)
def test_batch_node_is_accepted_in_a_retried_part_that_never_needs_a_second_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, max_attempts: object, ai_tool: str
) -> None:
    _with_credential(monkeypatch, True)
    retry = {**_RETRIED_IN_A_BRANCH["check"]["retry"], "max_attempts": max_attempts}
    nodes = {**_RETRIED_IN_A_BRANCH, "check": {**_RETRIED_IN_A_BRANCH["check"], "retry": retry}}
    (tmp_path / "pipeline.config.json").write_text('{"orchestrator.max_iterations": 0}')

    config = _startup(tmp_path, nodes, ai_tool)

    assert any(node.batch for node in config.nodes)
