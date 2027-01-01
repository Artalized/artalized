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

"""A retry budget that follows a declared setting (REQ-PIPELINE-145).

``retry.max_attempts: {setting: <id>, offset: <int>}`` is the run's value of the declared
integer setting plus the offset, resolved when the run starts and recorded on the run.
"""

import json

import pytest

import tests._helpers as h
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from tests.test_bounded_retry_execution import (
    _branch_retry_nodes,
    _BranchScript,
    _retry_pipeline,
    _run_with_identity,
    _typed_or_plain,
)

SETTING = "orchestrator.max_iterations"


def _write_budgeted_pipeline(tmp_path, setting_value, *, budget=None):
    nodes = _retry_pipeline(max_attempts=0)
    nodes["decide"]["retry"]["max_attempts"] = budget or {"setting": SETTING, "offset": 1}
    path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    (tmp_path / "pipeline.config.json").write_text(json.dumps({SETTING: setting_value}))
    return path


@pytest.mark.parametrize(("setting_value", "expected_runs"), [(0, 2), (2, 4)])
def test_the_budget_is_the_runs_setting_plus_the_offset_and_the_run_records_it(
    tmp_path, setting_value, expected_runs
):
    pipeline_path = _write_budgeted_pipeline(tmp_path, setting_value)

    def always_retry(node, *args, **kwargs):
        if node.id == "decide":
            return json.dumps({"verdict": "retry"}), None
        return _typed_or_plain(node, "ok"), None

    executed, _, _, run_id, identity_store = _run_with_identity(
        tmp_path, "pipe-retry-budget", pipeline_path, always_retry
    )

    assert executed.count("decide") == expected_runs
    assert executed.count("downstream") == 1
    recorded = identity_store.get_run_config_record(run_id)["retry_budgets"]
    assert recorded == {
        "test-pipeline": {
            "decide": {
                "setting": SETTING,
                "offset": 1,
                "value": str(setting_value),
                "max_attempts": setting_value + 1,
            }
        }
    }


def test_a_setting_bounds_the_retry_of_each_fan_out_branch(tmp_path):
    nodes = _branch_retry_nodes()
    nodes["decide"]["retry"]["max_attempts"] = {"setting": SETTING, "offset": 1}
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    (tmp_path / "pipeline.config.json").write_text(json.dumps({SETTING: 2}))
    script = _BranchScript({"a": ["retry"], "b": ["retry"]})

    _run_with_identity(tmp_path, "pipe-branch-budget", pipeline_path, script)

    assert (script.count("decide", "a"), script.count("decide", "b")) == (4, 4)


@pytest.mark.parametrize(
    ("setting_value", "budget", "named"),
    [
        (2, {"setting": "missing.setting"}, "not declared"),
        ("two", {"setting": SETTING}, "declared as string"),
        (2.5, {"setting": SETTING}, "not a whole number"),
        (1, {"setting": SETTING, "offset": -2}, "resolves to -1"),
        (1, {"setting": SETTING, "offset": "one"}, "offset"),
        (1, {"setting": SETTING, "step": 1}, "unexpected"),
    ],
)
def test_a_budget_that_cannot_resolve_is_refused_at_startup_naming_the_node(
    tmp_path, setting_value, budget, named
):
    pipeline_path = _write_budgeted_pipeline(tmp_path, setting_value, budget=budget)

    with pytest.raises(Exception) as refusal:
        validate_pipeline_startup(tmp_path, pipeline_path)

    assert isinstance(refusal.value, (PipelineStartupError, ValueError))
    assert "decide" in str(refusal.value) and named in str(refusal.value)
