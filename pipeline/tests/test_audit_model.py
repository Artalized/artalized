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

"""REQ-PIPELINE-107: the audit vocabulary and option validation."""

import pytest

from artalized_pipeline.audit_model import (
    SCOPES,
    AuditOption,
    AuditOptionError,
    is_deterministic,
    parse_audit_option,
)


def test_vocabulary_is_the_five_scopes_in_order() -> None:
    assert SCOPES == ("intent", "correctness", "efficiency", "fit", "robustness")


def test_parse_accepts_a_subset_and_dedupes_in_canonical_order() -> None:
    option = parse_audit_option({"scopes": ["fit", "intent", "fit"], "agent_sample": 2})
    assert option == AuditOption(scopes=("intent", "fit"), agent_sample=2)


def test_parse_defaults_sample_to_none() -> None:
    assert parse_audit_option({"scopes": ["intent"]}).agent_sample is None


@pytest.mark.parametrize(
    "value",
    [
        None,
        "intent",
        [],
        {},
        {"scopes": []},
        {"scopes": "intent"},
        {"scopes": ["bogus"]},
        {"scopes": ["intent"], "agent_sample": 0},
        {"scopes": ["intent"], "agent_sample": -1},
        {"scopes": ["intent"], "agent_sample": True},
        {"scopes": ["intent"], "agent_sample": "3"},
        {"scopes": ["intent"], "extra": 1},
    ],
)
def test_parse_rejects_malformed_options(value) -> None:
    with pytest.raises(AuditOptionError):
        parse_audit_option(value)


def test_a_recorded_option_is_read_back() -> None:
    recorded = '{"agent_sample": 4, "scopes": ["intent", "robustness"]}'
    assert AuditOption.from_json(recorded) == AuditOption(("intent", "robustness"), 4)


@pytest.mark.parametrize("text", ["not json", "[]", '{"scopes": []}', "null"])
def test_from_json_rejects_unparseable_or_invalid_text(text: str) -> None:
    with pytest.raises(AuditOptionError):
        AuditOption.from_json(text)


@pytest.mark.parametrize(
    ("node_type", "expected"),
    [
        ("agent", False),
        ("pipeline", False),
        ("script", True),
        ("agent_router", True),
        ("review", True),
        ("merge", True),
        ("fan-out", True),
    ],
)
def test_is_deterministic_classification(node_type: str, expected: bool) -> None:
    assert is_deterministic(node_type) is expected
