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

from artalized_pipeline.models import (
    VALID_WATCH_CONDITION_TYPES,
    ContextMode,
    FanOutConfig,
    InputRef,
    NodeType,
    PipelineConfig,
    PipelineNode,
    StartNodeConfig,
    WatchCondition,
    WatchNodeConfig,
)


class TestNodeType:
    def test_all_four_types_defined(self):
        assert NodeType.SCRIPT == "script"
        assert NodeType.AGENT == "agent"
        assert NodeType.AGENT_ROUTER == "agent_router"

    def test_start_type_defined(self):
        assert NodeType.START == "start"

    def test_watch_type_defined(self):
        assert NodeType.WATCH == "watch"

    def test_fan_out_type_defined(self):
        assert NodeType.FAN_OUT == "fan-out"

    def test_merge_type_defined(self):
        assert NodeType.MERGE == "merge"

    def test_node_type_is_string_enum(self):
        assert isinstance(NodeType.AGENT, str)


class TestContextMode:
    def test_both_modes_defined(self):
        assert ContextMode.FRESH == "fresh"
        assert ContextMode.SHARED == "shared"


class TestPipelineNode:
    def test_minimal_node_defaults(self):
        node = PipelineNode(id="analyze", type=NodeType.AGENT)

        assert node.id == "analyze"
        assert node.type == NodeType.AGENT
        assert node.skill is None
        assert node.script is None
        assert node.model is None
        assert node.context == ContextMode.FRESH
        assert node.additional_context is None
        assert node.input_map == {}

    def test_node_with_upstream_input(self):
        node = PipelineNode(
            id="review",
            type=NodeType.AGENT,
            skill="acme.review",
            input_map={"upstream_output": "${nodes.implement.output}"},
        )

        assert bool(node.input_map)
        assert node.input_map == {"upstream_output": "${nodes.implement.output}"}

    def test_node_with_pipeline_variable_input(self):
        node = PipelineNode(
            id="start",
            type=NodeType.SCRIPT,
            script="scripts/init.sh",
            input_map={"requirement_file": "${pipeline.requirement_file}"},
        )

        assert node.input_map == {"requirement_file": "${pipeline.requirement_file}"}

    def test_script_node_fields(self):
        node = PipelineNode(
            id="build",
            type=NodeType.SCRIPT,
            script="scripts/build.sh",
        )

        assert node.script == "scripts/build.sh"

    def test_workflow_node_with_model_and_context(self):
        node = PipelineNode(
            id="implement",
            type=NodeType.AGENT,
            skill="acme.implement",
            model="sonnet",
            context=ContextMode.SHARED,
            additional_context="Fix the issues",
        )

        assert node.model == "sonnet"
        assert node.context == ContextMode.SHARED
        assert node.additional_context == "Fix the issues"

    def test_interactive_defaults_to_false(self):
        node = PipelineNode(id="ask", type=NodeType.SCRIPT, script="echo hi")
        assert node.interactive is False

    def test_interactive_can_be_true(self):
        node = PipelineNode(id="ask", type=NodeType.SCRIPT, script="echo hi", interactive=True)
        assert node.interactive is True

    def test_input_map_is_independent_across_nodes(self):
        node_a = PipelineNode(id="a", type=NodeType.AGENT_ROUTER)
        node_b = PipelineNode(id="b", type=NodeType.AGENT_ROUTER)
        node_a.input_map["upstream_output"] = "${nodes.seed.output}"

        assert node_b.input_map == {}


class TestInputRef:
    def test_absent_by_default(self):
        ref = InputRef()
        assert ref.is_absent
        assert not ref.is_upstream

    def test_upstream_detected(self):
        ref = InputRef(upstream_node="a", output_channel="output")
        assert ref.is_upstream
        assert not ref.is_absent
        assert ref.upstream_node == "a"
        assert ref.output_channel == "output"

    def test_absent_when_no_upstream(self):
        ref = InputRef(upstream_node=None, output_channel=None)
        assert ref.is_absent
        assert not ref.is_upstream


class TestPipelineConfig:
    def test_minimal_config(self):
        config = PipelineConfig(
            id="my-pipeline",
            ai_tool="claude",
            nodes=[PipelineNode(id="step", type=NodeType.SCRIPT)],
        )

        assert config.id == "my-pipeline"
        assert config.ai_tool == "claude"
        assert len(config.nodes) == 1
        assert config.confidence_threshold is None

    def test_config_with_confidence_threshold(self):
        config = PipelineConfig(
            id="guarded",
            ai_tool="claude",
            nodes=[],
            confidence_threshold="HIGH",
        )

        assert config.confidence_threshold == "HIGH"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-006: StartNodeConfig
# ---------------------------------------------------------------------------


class TestStartNodeConfig:
    def test_required_branch_field(self):
        cfg = StartNodeConfig(run_lane="main")
        assert cfg.run_lane == "main"

    def test_defaults(self):
        cfg = StartNodeConfig(run_lane="main")
        assert cfg.max_concurrent_runs == 1
        assert cfg.on_cap_reached == "queue"

    def test_custom_values(self):
        cfg = StartNodeConfig(run_lane="ci", max_concurrent_runs=3, on_cap_reached="cancel_oldest")
        assert cfg.max_concurrent_runs == 3
        assert cfg.on_cap_reached == "cancel_oldest"

    def test_pipeline_node_accepts_start_config(self):
        node = PipelineNode(
            id="trigger",
            type=NodeType.START,
            start_config=StartNodeConfig(run_lane="main"),
        )
        assert node.start_config is not None
        assert node.start_config.run_lane == "main"
        assert node.skill is None
        assert node.script is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-007: WatchCondition and WatchNodeConfig
# ---------------------------------------------------------------------------


class TestWatchCondition:
    def test_required_type_field(self):
        cond = WatchCondition(type="git.commit")
        assert cond.type == "git.commit"

    def test_defaults_are_none(self):
        cond = WatchCondition(type="git.commit")
        assert cond.events is None
        assert cond.path is None
        assert cond.cron is None

    def test_pr_review_events(self):
        cond = WatchCondition(type="git.pr_review", events=["approved", "changes_requested"])
        assert cond.events == ["approved", "changes_requested"]

    def test_fs_change_path(self):
        cond = WatchCondition(type="fs.change", path="src/**/*.py")
        assert cond.path == "src/**/*.py"

    def test_schedule_cron(self):
        cond = WatchCondition(type="schedule", cron="0 9 * * 1-5")
        assert cond.cron == "0 9 * * 1-5"


class TestValidWatchConditionTypes:
    def test_all_five_types_present(self):
        expected = {"git.commit", "git.pr_review", "git.pr_opened", "fs.change", "schedule"}
        assert VALID_WATCH_CONDITION_TYPES == expected

    def test_is_frozenset(self):
        assert isinstance(VALID_WATCH_CONDITION_TYPES, frozenset)


class TestWatchNodeConfig:
    def test_required_condition_field(self):
        cfg = WatchNodeConfig(condition=WatchCondition(type="git.commit"))
        assert cfg.condition.type == "git.commit"

    def test_branch_defaults_to_empty(self):
        cfg = WatchNodeConfig(condition=WatchCondition(type="git.commit"))
        assert cfg.run_lane == ""

    def test_cap_defaults(self):
        cfg = WatchNodeConfig(condition=WatchCondition(type="fs.change"))
        assert cfg.max_concurrent_runs == 1
        assert cfg.on_cap_reached == "queue"

    def test_custom_branch_and_cap(self):
        cfg = WatchNodeConfig(
            condition=WatchCondition(type="schedule", cron="0 * * * *"),
            run_lane="nightly",
            max_concurrent_runs=2,
            on_cap_reached="drop",
        )
        assert cfg.run_lane == "nightly"
        assert cfg.max_concurrent_runs == 2
        assert cfg.on_cap_reached == "drop"

    def test_pipeline_node_accepts_watch_config(self):
        node = PipelineNode(
            id="gate",
            type=NodeType.WATCH,
            watch_config=WatchNodeConfig(
                condition=WatchCondition(type="git.commit"),
                run_lane="main",
            ),
        )
        assert node.watch_config is not None
        assert node.watch_config.condition.type == "git.commit"
        assert node.watch_config.run_lane == "main"
        assert node.start_config is None
        assert node.skill is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-012: FanOutConfig
# ---------------------------------------------------------------------------


class TestFanOutConfig:
    def test_items_required(self):
        cfg = FanOutConfig(items=["us-east", "eu-west"])
        assert cfg.items == ["us-east", "eu-west"]

    def test_pipeline_node_accepts_fan_out_config(self):
        node = PipelineNode(
            id="regions",
            type=NodeType.FAN_OUT,
            fan_out_config=FanOutConfig(items=["a", "b", "c"]),
        )
        assert node.fan_out_config is not None
        assert node.fan_out_config.items == ["a", "b", "c"]
        assert node.start_config is None
        assert node.watch_config is None
        assert node.pipeline_node_config is None

    def test_pipeline_node_default_fan_out_config_is_none(self):
        node = PipelineNode(id="x", type=NodeType.SCRIPT)
        assert node.fan_out_config is None
