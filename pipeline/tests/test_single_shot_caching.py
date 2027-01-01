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

"""REQ-PIPELINE-091: single-shot agent classification and prompt-caching env."""

import json
import logging
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.binding import contract_file_path
from artalized_pipeline.engine import (
    classify_single_shot_agent_ids,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.runner import (
    _CACHE_TTL_ENV_VAR,
    _prompt_caching_env,
    execute_agent_node,
)

_QUALIFYING = {
    "type": "agent",
    "prompt": "Summarise.",
    "tools": [],
    "interpolate_inputs": True,
    "input": {"text": "${nodes.begin.output}"},
}


def _classify(tmp_path: Path, nodes: dict, **pipeline_fields):
    all_nodes = {"begin": {"type": "start", "run_lane": "main"}, **nodes}
    path = h.write_pipeline(tmp_path, h.minimal_pipeline(all_nodes, **pipeline_fields))
    config = load_pipeline_config(path)
    node_by_id = {node.id: node for node in config.nodes}
    return config, classify_single_shot_agent_ids(config, node_by_id, tmp_path)


def _variant(**overrides) -> dict:
    node = {**_QUALIFYING, **overrides}
    for key, value in overrides.items():
        if value is None:
            del node[key]
    return node


class TestClassification:
    def test_fully_qualifying_node(self, tmp_path):
        _, ids = _classify(tmp_path, {"solo": _variant()})

        assert ids == frozenset({"solo"})

    def test_node_without_inputs_qualifies(self, tmp_path):
        _, ids = _classify(tmp_path, {"solo": {"type": "agent", "prompt": "Hi.", "tools": []}})

        assert ids == frozenset({"solo"})

    def test_pipeline_level_cache_ttl_does_not_disqualify(self, tmp_path):
        _, ids = _classify(tmp_path, {"solo": _variant()}, cache_ttl="1h")

        assert ids == frozenset({"solo"})

    @pytest.mark.parametrize(
        "overrides",
        [
            pytest.param({"tools": None}, id="tools-omitted"),
            pytest.param({"tools": ["Read"]}, id="tools-non-empty"),
            pytest.param({"interactive": True}, id="interactive"),
            pytest.param({"cache_ttl": "5m"}, id="node-cache-ttl"),
            pytest.param({"interpolate_inputs": None}, id="read-input-delivery"),
            pytest.param({"outputs": {"result": {"type": "string"}}}, id="inline-outputs"),
        ],
    )
    def test_disqualifying_own_field(self, tmp_path, overrides):
        _, ids = _classify(tmp_path, {"solo": _variant(**overrides)})

        assert ids == frozenset()

    def test_non_agent_node_is_never_classified(self, tmp_path):
        _, ids = _classify(tmp_path, {"run": {"type": "script", "script": "x.sh"}})

        assert ids == frozenset()

    @pytest.mark.parametrize(
        ("contract_body", "expected"),
        [
            pytest.param({"output": {"result": {"type": "string"}}}, frozenset(), id="outputs"),
            pytest.param({}, frozenset({"solo"}), id="no-outputs"),
        ],
    )
    def test_contract_output_keys_decide_qualification(self, tmp_path, contract_body, expected):
        contract_path = contract_file_path(tmp_path, "c.impl")
        contract_path.parent.mkdir(parents=True, exist_ok=True)
        contract_path.write_text(json.dumps(contract_body))
        h.write_model_mapping(tmp_path)
        node = {"type": "agent", "contract": "c.impl", "tools": []}

        _, ids = _classify(tmp_path, {"solo": node})

        assert ids == expected

    @pytest.mark.parametrize("context", ["shared", "fork"])
    def test_shared_or_fork_context_disqualifies(self, tmp_path, context):
        _, ids = _classify(
            tmp_path,
            {"base": _variant(), "solo": _variant(context=context, base_session="base")},
        )

        assert "solo" not in ids

    def test_explicit_base_session_consumer_disqualifies_the_base(self, tmp_path):
        _, ids = _classify(
            tmp_path,
            {
                "base": _variant(),
                "child": _variant(context="shared", base_session="base"),
            },
        )

        assert "base" not in ids

    def test_implicit_predecessor_consumer_disqualifies_the_base(self, tmp_path):
        _, ids = _classify(
            tmp_path,
            {
                "base": _variant(),
                "child": {
                    "type": "agent",
                    "prompt": "Continue.",
                    "context": "shared",
                    "input": {"prior": "${nodes.base.output}"},
                },
            },
        )

        assert "base" not in ids

    def test_pipeline_node_base_session_disqualifies_the_base(self, tmp_path):
        _, ids = _classify(
            tmp_path,
            {
                "base": _variant(),
                "sub": {
                    "type": "pipeline",
                    "pipeline": "callee",
                    "base_session": "base",
                    "input": {"upstream_output": "${nodes.base.output}"},
                },
            },
        )

        assert "base" not in ids

    def test_review_producer_disqualifies(self, tmp_path):
        _, ids = _classify(
            tmp_path,
            {
                "producer": _variant(),
                "gate": {
                    "type": "review",
                    "input": {"subject": "${nodes.producer.output}"},
                },
            },
        )

        assert "producer" not in ids

    def test_unrelated_node_in_same_pipeline_still_qualifies(self, tmp_path):
        _, ids = _classify(
            tmp_path,
            {
                "base": _variant(),
                "child": _variant(context="shared", base_session="base"),
                "other": _variant(),
            },
        )

        assert ids == frozenset({"other"})


class TestPromptCachingEnv:
    def test_qualifying_node_disables_caching_and_gets_no_ttl_var(self, tmp_path):
        config, ids = _classify(tmp_path, {"solo": _variant()}, cache_ttl="1h")
        config.single_shot_agent_ids = ids
        node = next(n for n in config.nodes if n.id == "solo")

        assert _prompt_caching_env(node, config) == {"DISABLE_PROMPT_CACHING": "1"}

    def test_non_qualifying_node_keeps_cache_ttl_behavior_unchanged(self, tmp_path):
        config, ids = _classify(
            tmp_path,
            {"solo": _variant(), "multi": _variant(tools=None)},
            cache_ttl="1h",
        )
        config.single_shot_agent_ids = ids
        node = next(n for n in config.nodes if n.id == "multi")

        assert _prompt_caching_env(node, config) == {_CACHE_TTL_ENV_VAR: "1h"}

    def test_non_qualifying_node_without_ttl_has_no_caching_variable(self, tmp_path):
        config, ids = _classify(tmp_path, {"multi": _variant(tools=None)})
        config.single_shot_agent_ids = ids
        node = next(n for n in config.nodes if n.id == "multi")

        assert _prompt_caching_env(node, config) == {}


def _spawned_env(tmp_path: Path, config, node_id: str) -> dict[str, str]:
    node = next(n for n in config.nodes if n.id == node_id)
    with h.patched_agent_spawn() as spawn:
        execute_agent_node(node, config, tmp_path, {}, "pipe-1", node_run_id="nr-1")
    return dict(spawn.call_args[0][1].env)


class TestSpawnedEnvironment:
    def test_only_the_single_shot_node_spawns_with_caching_disabled(self, tmp_path):
        config, ids = _classify(tmp_path, {"solo": _variant(), "multi": _variant(tools=None)})
        config.ai_tool = "claude"
        config.single_shot_agent_ids = ids

        solo_env = _spawned_env(tmp_path, config, "solo")
        multi_env = _spawned_env(tmp_path, config, "multi")

        assert solo_env["DISABLE_PROMPT_CACHING"] == "1"
        assert not [name for name in multi_env if name.startswith("DISABLE_PROMPT_CACHING")]

    def test_no_node_spawns_with_nonessential_traffic_disabled(self, tmp_path):
        # With this variable set the CLI's ToolSearch cannot find the deferred
        # MCP tool `write_output`, so every node that must call it fails.
        config, ids = _classify(tmp_path, {"solo": _variant(), "multi": _variant(tools=None)})
        config.ai_tool = "claude"
        config.single_shot_agent_ids = ids

        for node_id in ("solo", "multi"):
            assert "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC" not in _spawned_env(
                tmp_path, config, node_id
            )


def _reference_pipeline_path(workspace: Path) -> Path:
    return (
        workspace
        / ".artalized"
        / "packs-fetched"
        / "reference"
        / "pipelines"
        / "example-single-shot-caching.yaml"
    )


class TestExampleSingleShotCachingReferencePipeline:
    """REQ-PIPELINE-091 AC-004/AC-006: the shipped reference pipeline separates
    the qualifying node from the non-qualifying one, and the run logs it.
    """

    def test_only_the_single_shot_node_qualifies(self, full_demo_workspace):
        config = validate_pipeline_startup(
            full_demo_workspace, _reference_pipeline_path(full_demo_workspace)
        )

        assert config.single_shot_agent_ids == frozenset({"single_shot"})

    def test_run_logs_the_decision_for_the_qualifying_node_only(
        self, full_demo_workspace, tmp_path, caplog
    ):
        store = h.make_store(tmp_path)
        h.register(store, "pipe-single-shot")

        with caplog.at_level(logging.INFO, logger="artalized_pipeline.engine"):
            with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
                run_pipeline(
                    "pipe-single-shot",
                    _reference_pipeline_path(full_demo_workspace),
                    full_demo_workspace,
                    store,
                )

        disabled = [
            record.getMessage()
            for record in caplog.records
            if "Prompt caching disabled" in record.getMessage()
        ]
        assert len(disabled) == 1
        assert "single_shot" in disabled[0]
        assert "multi_turn" not in disabled[0]
