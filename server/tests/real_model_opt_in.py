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

"""Opt-in gate for the tests that invoke a real AI model.

A test that runs a real model costs money on every run and depends on model behaviour
and on the operator's login and quota, so the automatic checks of a change (the
acme lifecycle's ``checks`` node runs the selected test files) must never run
one. Such a test carries the ``real_model_e2e`` marker; the suite's ``conftest.py``
skips every marked test unless ``ARTALIZED_RUN_REAL_MODEL_E2E=1`` is set. Tests that
drive the mock agent (``artalized-mock-agent``) or a scripted fake are not real-model
tests and carry no marker.
"""

from __future__ import annotations

from collections.abc import Mapping

OPT_IN_ENV_VAR = "ARTALIZED_RUN_REAL_MODEL_E2E"
MARKER_NAME = "real_model_e2e"


def real_model_skip_reason(environment: Mapping[str, str]) -> str | None:
    """The skip reason of a real-model test, or None when the operator opted in."""
    if environment.get(OPT_IN_ENV_VAR) == "1":
        return None
    return (
        "opt-in test: it invokes a real AI model, which costs money per run and depends on "
        f"model behaviour and the operator's login and quota; set {OPT_IN_ENV_VAR}=1 to run it"
    )
