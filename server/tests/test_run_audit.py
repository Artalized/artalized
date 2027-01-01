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

"""REQ-PIPELINE-107: the verdict parsing and validation the deep audit reuses."""

from __future__ import annotations

import pytest

from artalized_server.node_history import inputs_digest
from artalized_server.run_audit import (
    InvalidVerdictError,
    ScopeSpec,
    extract_verdict_object,
    validate_item_response,
    validate_verdict,
)
from tests.run_audit_world import pass_verdict


def test_validate_item_response_guards_a_scope_missing_from_the_catalog() -> None:
    """bug-009: `catalog[scope]` is never indexed for a scope the catalog lacks."""
    item = {
        "item_id": "i",
        "scopes": [
            {"scope": "intent", "scope_version": 1},
            {"scope": "correctness", "scope_version": 1},
        ],
    }
    answer_object = extract_verdict_object(pass_verdict(item))

    results = validate_item_response(answer_object, item, {"intent": ScopeSpec(1, frozenset())})

    assert results["intent"].verdict == "pass"
    assert isinstance(results["correctness"], InvalidVerdictError)
    assert "missing from the auditor pack's scope catalog" in str(results["correctness"])


def test_inputs_digest_is_stable_and_absent_only_when_unavailable() -> None:
    assert inputs_digest({"a": "1", "b": "2"}) == inputs_digest({"b": "2", "a": "1"})
    assert inputs_digest({"a": "1"}) != inputs_digest({"a": "2"})
    assert inputs_digest({}) is not None
    assert inputs_digest(None) is None


def test_extract_verdict_object_reads_the_last_fenced_block() -> None:
    text = 'x\n```json\n{"verdict": "pass"}\n```\nmore\n```json\n{"verdict": "finding"}\n```'

    assert extract_verdict_object(text) == {"verdict": "finding"}


def test_extract_verdict_object_accepts_a_bare_json_object() -> None:
    assert extract_verdict_object('{"verdict": "pass"}') == {"verdict": "pass"}


@pytest.mark.parametrize("text", [None, "", "no verdict here", "```json\n[1]\n```"])
def test_extract_verdict_object_rejects_unreadable_output(text: str | None) -> None:
    with pytest.raises(InvalidVerdictError):
        extract_verdict_object(text)


def test_finding_without_a_severity_is_invalid() -> None:
    spec = ScopeSpec(1, frozenset())

    with pytest.raises(InvalidVerdictError):
        validate_verdict({"verdict": "finding", "reason": "r"}, "intent", spec)


def test_pass_drops_any_severity() -> None:
    spec = ScopeSpec(1, frozenset())

    validated = validate_verdict(
        {"verdict": "pass", "reason": "r", "severity": "warn"}, "intent", spec
    )

    assert validated.severity is None


def test_pass_verdict_factory_is_valid_json_in_a_fence() -> None:
    item = {"item_id": "i", "scopes": [{"scope": "intent", "scope_version": 1}]}
    answered = extract_verdict_object(pass_verdict(item))
    assert answered["verdicts"] == [
        {"scope": "intent", "verdict": "pass", "reason": "Evidence satisfies it."}
    ]
