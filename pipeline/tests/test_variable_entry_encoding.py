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

"""REQ-FEATURE-004: one shared encoding for a persisted output variable (bug-002)."""

from __future__ import annotations

import pytest

from artalized_pipeline.state import encode_variable_entry


@pytest.mark.parametrize(
    ("value", "encoded", "label"),
    [
        ("plain", "plain", "string"),
        (3, "3", "number"),
        (True, "true", "boolean"),
        ({"a": 1}, '{"a": 1}', "object"),
        ([1, "x"], '[1, "x"]', "list"),
    ],
)
def test_entry_encodes_the_value_and_labels_its_type(
    value: object, encoded: str, label: str
) -> None:
    assert encode_variable_entry("key", value) == ("key", encoded, label)
