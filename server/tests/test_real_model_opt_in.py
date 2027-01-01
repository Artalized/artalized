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

"""The real-model opt-in gate skips without ARTALIZED_RUN_REAL_MODEL_E2E=1."""

import pytest

from tests.real_model_opt_in import MARKER_NAME, OPT_IN_ENV_VAR, real_model_skip_reason


def test_skips_without_the_variable_and_names_how_to_enable_it() -> None:
    reason = real_model_skip_reason({})

    assert reason is not None
    assert f"{OPT_IN_ENV_VAR}=1" in reason


@pytest.mark.parametrize("value", ["", "0", "true", "yes"])
def test_skips_when_the_variable_is_not_exactly_one(value: str) -> None:
    assert real_model_skip_reason({OPT_IN_ENV_VAR: value}) is not None


def test_runs_when_the_variable_is_one() -> None:
    assert real_model_skip_reason({OPT_IN_ENV_VAR: "1"}) is None


def test_model_e2e_module_carries_the_marker() -> None:
    from tests.integration import test_mcp_e2e

    marks = [mark.name for mark in test_mcp_e2e.pytestmark]

    assert MARKER_NAME in marks
