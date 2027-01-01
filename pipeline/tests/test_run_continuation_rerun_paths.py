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

"""A rerun request names a node of a called pipeline by its path in the printed plan.

``artalized runs continue --dry-run`` prints ``call_implement/verify/checks``; passing that
path to ``--rerun`` used to be ignored silently, because each called pipeline compared the
request against its own bare node ids only.
"""

from artalized_pipeline.run_continuation import ContinuationContext


def _context(*rerun: str) -> ContinuationContext:
    return ContinuationContext(source_run_id="run-1", source_scope="run-1", rerun=frozenset(rerun))


def test_a_path_reaches_the_called_pipeline_without_its_head() -> None:
    implement = _context("call_implement/verify/checks").child(
        "uuid-impl", short_id="call_implement"
    )
    verify = implement.child("uuid-verify", short_id="verify")

    assert implement.rerun == frozenset({"verify/checks"})
    assert verify.rerun == frozenset({"checks"})


def test_a_path_through_another_calling_node_does_not_reach_this_one() -> None:
    review = _context("call_implement/verify/checks").child("uuid-review", short_id="call_review")

    assert review.rerun == frozenset()


def test_a_bare_id_still_names_the_node_in_every_called_pipeline() -> None:
    verify = (
        _context("checks")
        .child("uuid-impl", short_id="call_implement")
        .child("uuid-verify", short_id="verify")
    )

    assert verify.rerun == frozenset({"checks"})


def test_the_source_scope_follows_the_storage_key_and_attempt() -> None:
    child = _context().child("uuid-impl", "#2", short_id="call_implement")

    assert child.source_scope == "run-1/uuid-impl#2"
