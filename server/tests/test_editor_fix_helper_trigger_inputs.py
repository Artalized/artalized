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

"""Trigger-time input refusal for the shipped ``editor-fix-helper`` pipeline (REQ-UI-104 bug-001).

The helper cannot run without an error class and a target file. A trigger that
omits either must be refused by the server's trigger validation -- before a run
row exists or any node is scheduled -- instead of being accepted and failing
mid-run in ``stage`` (TRD: Fail Fast at Startup).
"""

from pathlib import Path

import pytest

from artalized_server.api import _validate_trigger_inputs
from artalized_server.hitl_scan import scan_pipeline_inputs

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
_HELPER_YAML = _REPO_ROOT / "packs" / "artalized" / "pipelines" / "editor-fix-helper.yaml"

# The inputs the editor's "Ask AI helper" action sends (the client's fix_helper.dart model).
_EDITOR_REQUEST = {
    "error_class": "schema_validation",
    "error_message": "Schema validation failed: None is not of type 'array'",
    "target_path": ".artalized/pipelines/broken.yaml",
    "document": "",
    "field_hint": "",
}


@pytest.fixture(scope="module")
def helper_schema():
    return scan_pipeline_inputs(_HELPER_YAML)


def test_a_bare_trigger_is_refused(helper_schema) -> None:
    error = _validate_trigger_inputs({}, helper_schema)
    assert error == "Missing required input: 'error_class'"


@pytest.mark.parametrize("missing", ["error_class", "target_path"])
def test_each_essential_input_is_required(helper_schema, missing: str) -> None:
    request = {key: value for key, value in _EDITOR_REQUEST.items() if key != missing}
    assert (
        _validate_trigger_inputs(request, helper_schema) == f"Missing required input: '{missing}'"
    )


@pytest.mark.parametrize("optional", ["error_message", "document", "field_hint"])
def test_context_inputs_stay_optional(helper_schema, optional: str) -> None:
    request = {key: value for key, value in _EDITOR_REQUEST.items() if key != optional}
    assert _validate_trigger_inputs(request, helper_schema) is None


def test_the_editor_request_is_accepted(helper_schema) -> None:
    assert _validate_trigger_inputs(dict(_EDITOR_REQUEST), helper_schema) is None
