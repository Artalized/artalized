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

import time
import uuid

from artalized_pipeline.ids import (
    new_branch_id,
    new_node_run_id,
    new_run_id,
    parse_watchdog_recovery_segment,
    watchdog_recovery_node_id,
)


def test_new_run_id_is_valid_uuid_v7() -> None:
    generated = new_run_id()
    parsed = uuid.UUID(generated)
    assert parsed.version == 7


def test_new_node_run_id_is_valid_uuid_v7() -> None:
    parsed = uuid.UUID(new_node_run_id())
    assert parsed.version == 7


def test_new_branch_id_is_valid_uuid_v7() -> None:
    parsed = uuid.UUID(new_branch_id())
    assert parsed.version == 7


def test_ids_are_unique_across_10000_calls() -> None:
    ids = {new_run_id() for _ in range(10_000)}
    assert len(ids) == 10_000


def test_uuid_v7_is_monotonically_sortable() -> None:
    # UUIDv7 embeds a ms-precision timestamp in the high bits, so lexical
    # sort order over IDs generated in sequence matches generation order.
    # Sample a few to avoid flakes from same-ms generation (which is allowed
    # by the spec) while still exercising the ordering guarantee at scale.
    batch_1 = [new_run_id() for _ in range(100)]
    time.sleep(0.002)
    batch_2 = [new_run_id() for _ in range(100)]
    assert max(batch_1) < min(batch_2)


def test_watchdog_recovery_node_id_qualifies_only_attempts_after_the_first() -> None:
    assert watchdog_recovery_node_id("deploy") == "deploy__agent_watchdog_recovery"
    assert watchdog_recovery_node_id("deploy", 1) == "deploy__agent_watchdog_recovery"
    assert watchdog_recovery_node_id("deploy", 3) == "deploy__agent_watchdog_recovery_3"


def test_parse_watchdog_recovery_segment_round_trips_every_node_id() -> None:
    branch_key = "fan.branches.0.nodes.deploy"
    for failed_key in ("deploy", "857eafa5-af2d-4e7a-9ab1-d4b155e9fdcd", branch_key):
        for attempt in (1, 2, 12):
            segment = watchdog_recovery_node_id(failed_key, attempt)
            assert parse_watchdog_recovery_segment(segment) == (failed_key, attempt)


def test_parse_watchdog_recovery_segment_rejects_a_pipeline_nodes_own_segment() -> None:
    assert parse_watchdog_recovery_segment("sub") is None
    assert parse_watchdog_recovery_segment("sub#attempt2") is None
    assert parse_watchdog_recovery_segment("__agent_watchdog_recovery") is None
