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

"""Unit tests for the pipeline-side run-failure-reason composition rule.

Cross-package agreement with the server's mirror is asserted separately by
``server/tests/test_failure_reason_contract.py`` (the server declares the
pipeline package as a dev-only dependency for exactly that test).
"""

import pytest

from artalized_pipeline.failure_reason import (
    FAILED_NODE_ORDER_BY,
    RUN_FAILURE_REASON_TEMPLATE,
    exception_reason,
    format_run_failure_reason,
    select_failed_node,
)


def _row(node_id, status, failure_reason=None, short_id=None):
    return {
        "node_id": node_id,
        "short_id": short_id,
        "status": status,
        "failure_reason": failure_reason,
    }


class TestExceptionReason:
    def test_returns_the_message_when_non_empty(self):
        assert exception_reason(ValueError("boom")) == "boom"

    def test_strips_surrounding_whitespace(self):
        assert exception_reason(ValueError("  boom  ")) == "boom"

    def test_names_the_exception_type_when_the_message_is_empty(self):
        assert exception_reason(RuntimeError()) == "RuntimeError (no message)"

    def test_names_the_exception_type_when_the_message_is_blank(self):
        assert exception_reason(RuntimeError("   ")) == "RuntimeError (no message)"


class TestFormatRunFailureReason:
    def test_renders_the_canonical_template(self):
        assert (
            format_run_failure_reason("optimize", "exit code 1")
            == "node 'optimize' failed: exit code 1"
        )

    def test_uses_the_shared_template_constant(self):
        assert RUN_FAILURE_REASON_TEMPLATE == "node '{label}' failed: {reason}"


class TestSelectFailedNode:
    def test_returns_none_when_no_row_is_failed(self):
        rows = [_row("scan", "completed", short_id="scan")]
        assert select_failed_node(rows) is None

    def test_returns_none_when_no_row_is_present(self):
        assert select_failed_node([]) is None

    @pytest.mark.parametrize("blank_reason", ["", None, "   \n\t "])
    def test_skips_a_failed_row_with_a_blank_reason(self, blank_reason):
        rows = [_row("ghost", "failed", blank_reason, short_id="ghost")]
        assert select_failed_node(rows) is None

    def test_prefers_short_id_over_node_id(self):
        rows = [_row("0193-uuid-key", "failed", "boom", short_id="optimize")]
        assert select_failed_node(rows) == ("optimize", "boom")

    def test_falls_back_to_node_id_when_short_id_is_absent(self):
        rows = [_row("0193-uuid-key", "failed", "boom", short_id=None)]
        assert select_failed_node(rows) == ("0193-uuid-key", "boom")

    def test_the_earliest_failed_row_with_a_reason_wins(self):
        rows = [
            _row("first", "failed", "root cause", short_id="first"),
            _row("second", "failed", "downstream fallout", short_id="second"),
        ]
        assert select_failed_node(rows) == ("first", "root cause")

    def test_a_reasonless_failed_row_does_not_outrank_a_later_real_one(self):
        rows = [
            _row("swept", "failed", "", short_id="swept"),
            _row("real", "failed", "PRECONDITION FAILED", short_id="real"),
        ]
        assert select_failed_node(rows) == ("real", "PRECONDITION FAILED")

    def test_relies_on_caller_supplied_order_rather_than_re_sorting(self):
        """`select_failed_node` trusts its input order (`FAILED_NODE_ORDER_BY`)
        rather than re-deriving it -- a row list handed in reverse chronological
        order picks the WRONG cause, which is the caller's ordering
        responsibility, not this function's."""
        rows = [
            _row("second", "failed", "downstream fallout", short_id="second"),
            _row("first", "failed", "root cause", short_id="first"),
        ]
        assert select_failed_node(rows) == ("second", "downstream fallout")


def test_failed_node_order_by_matches_the_engine_query_contract():
    assert FAILED_NODE_ORDER_BY == "start_timestamp ASC, rowid ASC"
