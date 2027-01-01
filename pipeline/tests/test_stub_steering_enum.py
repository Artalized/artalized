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

"""A forced stub path violates an enum output's condition with a permitted value.

An interaction's ``<ID>_CHOICE`` output is an ``enum``; steering it away from
``decline`` must pick another declared value, or the stubbed node's own output
validation refuses the synthesized ``not-decline``.
"""

from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.retry_when_steering import apply_forced_when_value
from artalized_pipeline.when_expr import parse_when_expression


def _condition(expression: str):
    return parse_when_expression(expression)


def test_violating_an_enum_equality_picks_another_declared_value() -> None:
    schema = {"ASK_CHOICE": OutputField(type="enum", values=("decline", "go", "again"))}
    synthesized: dict[str, object] = {"ASK_CHOICE": "decline"}

    apply_forced_when_value(
        _condition("nodes.ask.ASK_CHOICE == 'decline'"), "false", synthesized, schema
    )

    assert synthesized["ASK_CHOICE"] == "go"


def test_satisfying_an_enum_inequality_picks_another_declared_value() -> None:
    schema = {"ASK_CHOICE": OutputField(type="enum", values=("go", "decline"))}
    synthesized: dict[str, object] = {"ASK_CHOICE": "go"}

    apply_forced_when_value(
        _condition("nodes.ask.ASK_CHOICE != 'decline'"), "true", synthesized, schema
    )

    assert synthesized["ASK_CHOICE"] == "go"


def test_a_plain_string_keeps_the_not_prefix() -> None:
    synthesized: dict[str, object] = {"MODE": "x"}

    apply_forced_when_value(_condition("nodes.ask.MODE == 'stop'"), "false", synthesized)

    assert synthesized["MODE"] == "not-stop"
