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
"""Coverage for the node lookup in ``demo/scripts/replay_demo.py`` (REQ-PIPELINE-108).

A real server reports a node run's ``node_id`` as the node's uuid, so the demo must find
a node by the name its ``node_identity`` ends in.
"""

import asyncio
import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest

_SCRIPT = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "replay_demo.py"

sys.path.insert(0, str(_SCRIPT.parent))
_spec = importlib.util.spec_from_file_location("replay_demo", _SCRIPT)
demo = importlib.util.module_from_spec(_spec)
sys.modules["replay_demo"] = demo
_spec.loader.exec_module(demo)


class _FakeConnection:
    def __init__(self, node_runs: list[dict[str, Any]]) -> None:
        self._node_runs = node_runs

    async def call(self, message: dict, *ok_types: str) -> dict:
        return {"type": "run", "run": {"node_runs": self._node_runs}}


_NODE_RUNS = [
    {"node_id": "9cb941a9-uuid", "node_identity": "reference:example-replay/begin"},
    {"node_id": "34ec0c92-uuid", "node_identity": "reference:example-replay/draft"},
    {"node_id": "133f2c12-uuid", "node_identity": None},
]


def test_a_node_is_found_by_the_name_its_identity_ends_in() -> None:
    identity = asyncio.run(demo.node_identity_of(_FakeConnection(_NODE_RUNS), "p", "r", "draft"))

    assert identity == "reference:example-replay/draft"


def test_an_unknown_node_name_is_a_demo_mismatch() -> None:
    with pytest.raises(demo.DemoMismatch):
        asyncio.run(demo.node_identity_of(_FakeConnection(_NODE_RUNS), "p", "r", "tally"))
