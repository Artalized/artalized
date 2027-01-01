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

"""REQ-EXTENSION-087: the failure evidence does not require a stdout-sourced output.

A generated wrapper declares ``output: stdout`` beside its typed outputs and reports through
``$ARTALIZED_OUTPUT_FILE``, printing nothing. The engine accepts the empty stdout value, so the
node's required outputs for a replay must not include it: the regression test node-repair writes
from the evidence would otherwise fail on a repaired node the engine itself passes.
"""

from types import SimpleNamespace

from artalized_pipeline.engine import _parse_script_output_schema
from artalized_pipeline.output_schema import validate_outputs
from artalized_pipeline.watchdog_repair import _declared_output_keys, _required_output_keys


def _wrapper_like_node() -> SimpleNamespace:
    schema, stdout_keys = _parse_script_output_schema(
        {
            "PROFILE": {"type": "string", "required": True},
            "PROFILE_EXECUTION_MODE": {"type": "string", "required": True},
            "output": "stdout",
        },
        "wrapper_node",
    )
    return SimpleNamespace(output_schema=schema, stdout_output_keys=stdout_keys)


def test_a_stdout_sourced_output_is_declared_but_not_required() -> None:
    node = _wrapper_like_node()

    assert _declared_output_keys(node) == ["PROFILE", "PROFILE_EXECUTION_MODE", "output"]
    assert _required_output_keys(node) == ["PROFILE", "PROFILE_EXECUTION_MODE"]


def test_the_engine_accepts_the_empty_stdout_value_the_evidence_no_longer_requires() -> None:
    node = _wrapper_like_node()

    validate_outputs(
        node.output_schema,
        {"PROFILE": "light", "PROFILE_EXECUTION_MODE": "folded", "output": ""},
        "wrapper_node",
    )
