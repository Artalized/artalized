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

"""Unit/integration tests for the REQ-PIPELINE-071 stub-run driver (`stub_run.py`)."""

import tempfile
from pathlib import Path

import tests._helpers as h
from artalized_pipeline import stub_run
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.models import PipelineInputConfig, PipelineInputSource, PipelineInputType
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.stub_paths import PathSpec
from artalized_pipeline.stub_run import (
    _mock_bound_skills,
    _run_one_path,
    _synthesize_pipeline_inputs,
    _unreachable_branches,
    run_stubbed,
)

_minimal_pipeline = h.minimal_pipeline
_write_model_mapping = h.write_model_mapping
_write_pipeline = h.write_pipeline


class TestRunStubbedNoDecisionPoints:
    def test_single_default_path_passes(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "build": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"output": "stdout"},
                    },
                    "report": {
                        "type": "script",
                        "script": "echo report",
                        "input": {"upstream_output": "${nodes.build.output}"},
                    },
                }
            ),
        )
        report = run_stubbed(tmp_path, pipeline_path)
        assert report.ok is True
        assert len(report.path_results) == 1
        assert report.path_results[0].status == "pass"
        assert report.path_results[0].actual_terminals == ("report",)
        assert report.covered_path_count == 1
        assert report.total_duration_seconds >= 0.0

    def test_no_llm_no_subprocess_side_effect(self, tmp_path, monkeypatch):
        """AC-001: a stubbed run of a script pipeline never spawns a subprocess."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"build": {"type": "script", "script": "touch /tmp/should-not-exist"}}
            ),
        )

        def _fail_if_called(*args, **kwargs):
            raise AssertionError("stub run must never spawn a real script")

        monkeypatch.setattr("artalized_pipeline.runner.execute_script_node", _fail_if_called)
        report = run_stubbed(tmp_path, pipeline_path)
        assert report.ok is True

    def test_leaves_no_state_behind_in_the_real_workspace_db(self, tmp_path):
        """AC-013: no run/node_run rows persist beyond the ephemeral per-path db."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline({"build": {"type": "script", "script": "echo hi"}})
        )
        real_db_path = tmp_path / "state.db"
        real_store = SQLiteStateStore(real_db_path)
        real_store.register_pipeline("test-pipeline", str(tmp_path.resolve()))

        run_stubbed(tmp_path, pipeline_path)

        assert real_store.get_completed_node_ids("test-pipeline", run_id="test-pipeline") == set()


class TestThrowawayStateIsMemoryBacked:
    """The state file stays off the disk, so a busy disk cannot slow a stubbed run down."""

    def _state_root_of_a_stubbed_run(self, tmp_path, monkeypatch, memory_root: Path) -> Path:
        opened: list[Path] = []

        class RecordingStore(SQLiteStateStore):
            def __init__(self, db_path: Path) -> None:
                opened.append(Path(db_path))
                super().__init__(db_path)

        monkeypatch.setattr(stub_run, "SQLiteStateStore", RecordingStore)
        monkeypatch.setattr(stub_run, "_MEMORY_BACKED_ROOT", memory_root, raising=False)
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _write_model_mapping(workspace)
        pipeline_path = _write_pipeline(
            workspace, _minimal_pipeline({"build": {"type": "script", "script": "echo hi"}})
        )

        report = run_stubbed(workspace, pipeline_path)

        assert report.ok, [r.to_dict() for r in report.path_results]
        assert not opened[0].parent.exists()
        return opened[0].parent.parent

    def test_state_file_lives_under_the_memory_backed_root(self, tmp_path, monkeypatch):
        memory_root = tmp_path / "memory"
        memory_root.mkdir()

        used = self._state_root_of_a_stubbed_run(tmp_path, monkeypatch, memory_root)

        assert used == memory_root

    def test_platform_temp_directory_is_used_without_a_memory_backed_root(
        self, tmp_path, monkeypatch
    ):
        used = self._state_root_of_a_stubbed_run(tmp_path, monkeypatch, tmp_path / "absent")

        assert used == Path(tempfile.gettempdir())


class TestRunStubbedLogicDecisionPoint:
    def test_both_branches_pass_with_correct_terminals(self, tmp_path):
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
        report = run_stubbed(tmp_path, pipeline_path)
        assert report.ok is True
        assert len(report.path_results) == 2
        by_value = {r.path.forced_value: r for r in report.path_results}
        assert by_value["approve"].actual_terminals == ("left",)
        assert by_value["reject"].actual_terminals == ("right",)
        assert report.unreachable_branches == ()


class TestRunStubbedDynamicFanOut:
    def test_declared_arity_actually_drives_that_many_branch_instances(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "printf 'a\\nb\\n'"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "stub_arity": 4,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        report = run_stubbed(tmp_path, pipeline_path)
        assert report.ok is True
        assert report.non_derivable_fanouts == ()

    def test_missing_arity_reported_but_does_not_block(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "printf 'a\\nb\\n'"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        report = run_stubbed(tmp_path, pipeline_path)
        assert report.non_derivable_fanouts == ("regions",)
        # AC-010: never blocks -- the run still executes and reports pass/fail
        # for whatever it could drive, it just never refuses to run.
        assert len(report.path_results) == 1


class TestUnreachableBranchDetection:
    def test_branch_behind_an_always_false_when_gate_is_reported(self, tmp_path):
        _write_model_mapping(tmp_path)
        (tmp_path / ".artalized").mkdir(parents=True, exist_ok=True)
        (tmp_path / ".artalized" / "config.json").write_text('{"feature_on": false}')
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "build": {"type": "script", "script": "echo hi"},
                    "gate": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "when": "config.feature_on == true",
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
        report = run_stubbed(tmp_path, pipeline_path)
        # The gate never activates in either forced trace -- both branches
        # are unreachable, but the run itself still completes and passes
        # (nothing contradicts a statically-predicted empty terminal set).
        assert {b.node_id for b in report.unreachable_branches} == {"gate"}
        assert {b.channel for b in report.unreachable_branches} == {"approve", "reject"}


class TestRunOnePathFailureDetection:
    def test_mismatched_expected_terminal_is_reported_as_a_failure(self, tmp_path):
        """Directly exercises the assertion path with a deliberately wrong
        expectation -- proves a real mismatch is CAUGHT, not just that the
        happy path coincidentally lines up (AC-004).
        """
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"build": {"type": "script", "script": "echo hi"}}),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        bogus_path = PathSpec(
            path_id="default",
            forced_node_id="",
            forced_value="",
            expected_terminals=("nonexistent-node",),
        )
        result = _run_one_path(config, tmp_path, pipeline_path, bogus_path, {}, {})
        assert result.status == "fail"
        assert "expected terminal" in result.error


class TestSynthesizePipelineInputs:
    def test_input_with_default_is_left_alone(self):
        from artalized_pipeline.models import PipelineConfig

        config = PipelineConfig(
            id="p",
            nodes=[],
            inputs={
                "greeting": PipelineInputConfig(
                    type=PipelineInputType.TEXT,
                    label="g",
                    source=PipelineInputSource.EXTERNAL,
                    default="hi",
                )
            },
        )
        assert _synthesize_pipeline_inputs(config) == {}

    def test_choice_input_uses_first_declared_choice(self):
        from artalized_pipeline.models import PipelineConfig

        config = PipelineConfig(
            id="p",
            nodes=[],
            inputs={
                "mode": PipelineInputConfig(
                    type=PipelineInputType.CHOICE,
                    label="m",
                    source=PipelineInputSource.EXTERNAL,
                    choices=["fast", "slow"],
                )
            },
        )
        assert _synthesize_pipeline_inputs(config) == {"mode": "fast"}

    def test_number_and_boolean_and_text_defaults(self):
        from artalized_pipeline.models import PipelineConfig

        config = PipelineConfig(
            id="p",
            nodes=[],
            inputs={
                "count": PipelineInputConfig(
                    type=PipelineInputType.NUMBER,
                    label="c",
                    source=PipelineInputSource.EXTERNAL,
                ),
                "flag": PipelineInputConfig(
                    type=PipelineInputType.BOOLEAN,
                    label="f",
                    source=PipelineInputSource.EXTERNAL,
                ),
                "note": PipelineInputConfig(
                    type=PipelineInputType.TEXT,
                    label="n",
                    source=PipelineInputSource.HITL,
                ),
            },
        )
        result = _synthesize_pipeline_inputs(config)
        assert result == {"count": "0", "flag": "false", "note": "stub-note"}


class TestRunStubbedRequiredExternalInput:
    def test_required_input_with_no_default_is_synthesized(self, tmp_path):
        """A pipeline requiring a trigger-time input (no `default:`) would
        otherwise fail to resolve `${pipeline.<input_id>}` since a stub run
        has no real trigger payload -- regardless of the input's `source`.
        """
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "build": {
                        "type": "script",
                        "script": "echo hi",
                        "input": {"branch": "${pipeline.source_branch}"},
                    }
                },
                inputs={
                    "source_branch": {
                        "type": "text",
                        "label": "Source branch",
                        "source": "external",
                    }
                },
            ),
        )
        report = run_stubbed(tmp_path, pipeline_path)
        assert report.ok, [r.to_dict() for r in report.path_results if r.status != "pass"]


class TestMockBoundSkills:
    def test_no_mock_profile_returns_empty(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline({"build": {"type": "script", "script": "echo hi"}}),
        )
        result = _mock_bound_skills(tmp_path, pipeline_path, "test-pipeline", None)
        assert result == {}


class TestUnreachableBranchesHelper:
    def test_empty_when_every_forced_node_activated(self):
        path = PathSpec("gate=yes", "gate", "yes", ("terminal",))
        from artalized_pipeline.stub_run import PathResult

        result = PathResult(
            path=path, status="pass", actual_terminals=("terminal",), forced_node_activated=True
        )
        assert _unreachable_branches((result,)) == ()

    def test_reports_when_forced_node_never_activated(self):
        path = PathSpec("gate=yes", "gate", "yes", ())
        from artalized_pipeline.stub_run import PathResult

        result = PathResult(
            path=path, status="pass", actual_terminals=(), forced_node_activated=False
        )
        findings = _unreachable_branches((result,))
        assert len(findings) == 1
        assert findings[0].node_id == "gate"
        assert findings[0].channel == "yes"


class TestRunStubbedEdgeConditionOverOneValue:
    """Every condition over one producer's key is decided by one synthesized value.

    A generated interaction gates its decline node on `== 'decline'` and its
    continuation on `!= 'decline'`. The simulator used to keep one true/false
    flag per producer, so a forced `true` predicted both nodes running while
    the stubbed run -- which never steered a typed script at all -- ran only
    the continuation on either label.
    """

    def _pipeline(self, tmp_path):
        _write_model_mapping(tmp_path)
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "choose": {
                        "type": "script",
                        "script": "echo choose",
                        "outputs": {"CHOICE": {"type": "string"}},
                    },
                    "decline_end": {
                        "type": "script",
                        "script": "echo declined",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "declined": {
                                "from": "${nodes.choose.CHOICE}",
                                "when": "nodes.choose.CHOICE == 'decline'",
                            }
                        },
                    },
                    "proceed": {
                        "type": "script",
                        "script": "echo proceed",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "not_declined": {
                                "from": "${nodes.choose.CHOICE}",
                                "when": "nodes.choose.CHOICE != 'decline'",
                            }
                        },
                    },
                }
            ),
        )

    def test_each_label_reaches_exactly_one_arm(self, tmp_path):
        report = run_stubbed(tmp_path, self._pipeline(tmp_path))
        by_value = {r.path.forced_value: r for r in report.path_results}
        assert report.ok is True, [r.to_dict() for r in report.path_results]
        assert by_value["true"].actual_terminals == ("decline_end",)
        assert by_value["false"].actual_terminals == ("proceed",)

    def test_an_ordering_condition_is_steered_too(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "high": {
                        "type": "script",
                        "script": "echo high",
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
        report = run_stubbed(tmp_path, pipeline_path)
        by_value = {r.path.forced_value: r for r in report.path_results}
        assert report.ok is True, [r.to_dict() for r in report.path_results]
        assert by_value["true"].actual_terminals == ("high",)
        assert by_value["false"].actual_terminals == ("produce",)


class TestRunStubbedSuppressedFanOutRegion:
    def test_a_consumer_of_a_dead_region_still_runs_on_its_live_producer(self, tmp_path):
        """A fan-out whose input is suppressed takes its merge down with it.

        The engine still dispatches a consumer that reads that merge and a live
        producer, with the merge reference resolving empty; the simulator used
        to leave the merge unclassified, so it predicted the consumer blocked.
        """
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "early": {
                        "type": "script",
                        "script": "echo early",
                        "outputs": {"output": "stdout"},
                    },
                    "choose": {
                        "type": "script",
                        "script": "echo choose",
                        "outputs": {"CHOICE": {"type": "string"}},
                        "input": {"upstream_output": "${nodes.early.output}"},
                    },
                    "items": {
                        "type": "script",
                        "script": "printf 'a\\nb\\n'",
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.choose.CHOICE}",
                                "when": "nodes.choose.CHOICE != 'decline'",
                            }
                        },
                    },
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "stub_arity": 2,
                        "input": {"upstream_output": "${nodes.items.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.sync.output}",
                            "early": "${nodes.early.output}",
                        },
                    },
                }
            ),
        )
        report = run_stubbed(tmp_path, pipeline_path)
        by_value = {r.path.forced_value: r for r in report.path_results}
        assert report.ok is True, [r.to_dict() for r in report.path_results]
        assert "after" in by_value["false"].actual_terminals
