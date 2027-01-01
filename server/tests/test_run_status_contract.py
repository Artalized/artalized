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

"""Contract test: the server's run-status literals must track the pipeline enum.

`api._VALID_RUN_STATUSES` mirrors the pipeline `RunStatus` enum values as string
literals across the intentional package boundary (the server does not import the
pipeline enum at runtime). This guards that mirror so a status added to the enum
fails loudly here instead of being silently rejected as a malformed `status`
filter on runs.list (REVIEW-001 #1).
"""

import re
from pathlib import Path

from artalized_pipeline.identity import NodeRunStatus, RunStatus
from artalized_server.api import _TERMINAL_RUN_STATUSES, _VALID_RUN_STATUSES

_WEBSOCKET_API_DOC = Path(__file__).resolve().parents[2] / "doc" / "server-websocket-api.md"


def test_valid_run_statuses_match_pipeline_enum() -> None:
    assert _VALID_RUN_STATUSES == {status.value for status in RunStatus}


def test_terminal_run_statuses_are_a_subset_of_the_enum() -> None:
    assert _TERMINAL_RUN_STATUSES <= {status.value for status in RunStatus}


def test_documented_node_run_status_set_matches_the_pipeline_enum() -> None:
    """bug-021: the published `node_run_state_changed` status set is a contract.

    `node_run_state_changed` is an add-on-facing public frame, and the emitters
    forward the engine's status verbatim. A documented set that names values the
    engine never emits (and omits ones it does) makes a third-party consumer
    switch on branches that never fire while missing every terminal transition.
    Pinned against the enum so the doc cannot drift from the wire again.
    """
    doc = _WEBSOCKET_API_DOC.read_text(encoding="utf-8")
    frame_start = doc.index('"type": "node_run_state_changed"')
    match = re.search(r'"status": "([a-z_|]+)"', doc[frame_start:])
    assert match is not None, "the frame must document its `status` value set"
    documented = set(match.group(1).split("|"))

    assert documented == {status.value for status in NodeRunStatus}
