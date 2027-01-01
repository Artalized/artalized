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

"""Trigger-time validation follows `InputDescriptor.required`.

A `source: hitl` input only pre-fills the gate that collects it, so leaving it out
at launch must not refuse the run: the gate asks at run time. The launcher offers
'skip' for exactly these inputs, and the server used to reject that choice.
"""

from artalized_server.api import _validate_trigger_inputs
from artalized_server.hitl_scan import InputDescriptor


def _hitl_choice() -> InputDescriptor:
    return InputDescriptor(
        input_id="approval_gate",
        label="Approve the validation result?",
        type="choice",
        source="hitl",
        dynamic=False,
        hitl_node="approve",
        choices=["Yes", "No"],
    )


def _external_text() -> InputDescriptor:
    return InputDescriptor(
        input_id="ticket", label="Ticket", type="text", source="external", dynamic=False
    )


def test_an_omitted_hitl_input_is_accepted() -> None:
    assert _validate_trigger_inputs({}, [_hitl_choice()]) is None


def test_a_supplied_hitl_choice_is_still_checked_against_its_choices() -> None:
    error = _validate_trigger_inputs({"approval_gate": "Maybe"}, [_hitl_choice()])
    assert error is not None
    assert "approval_gate" in error


def test_an_omitted_external_input_without_a_default_is_still_refused() -> None:
    error = _validate_trigger_inputs({}, [_hitl_choice(), _external_text()])
    assert error == "Missing required input: 'ticket'"
