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

"""Tests for the Autonomous Pipeline Monitor patch-field allowlist (REQ-PLATFORM-030)."""

from artalized_server.patch_guard import (
    MONITOR_PATCHABLE_FIELDS,
    disallowed_patch_fields,
)


def test_allowlist_is_model_and_additional_context_only():
    assert MONITOR_PATCHABLE_FIELDS == {"model", "additional_context"}


def test_disallowed_patch_fields_empty_for_empty_patch():
    assert disallowed_patch_fields({}) == []


def test_disallowed_patch_fields_empty_when_only_allowed_keys():
    assert disallowed_patch_fields({"model": "opus", "additional_context": "x"}) == []


def test_disallowed_patch_fields_reports_structural_keys():
    assert disallowed_patch_fields({"id": "x", "type": "script", "model": "opus"}) == [
        "id",
        "type",
    ]


def test_disallowed_patch_fields_reports_input_and_converge():
    assert disallowed_patch_fields({"input": {}, "converge": []}) == ["converge", "input"]
