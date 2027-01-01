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

"""The run API returns a node run's config-region record (REQ-PIPELINE-143)."""

import json
import sqlite3

from artalized_server.run_monitor import _node_run_row_to_dict


def _row(prompt_resolution: str | None) -> sqlite3.Row:
    connection = sqlite3.connect(":memory:")
    connection.row_factory = sqlite3.Row
    connection.execute(
        "CREATE TABLE node_runs (id TEXT, run_id TEXT, node_id TEXT, status TEXT, "
        "start_timestamp TEXT, end_timestamp TEXT, prompt_resolution TEXT)"
    )
    connection.execute(
        "INSERT INTO node_runs VALUES ('nr', 'r', 'review', 'completed', 't', 't', ?)",
        (prompt_resolution,),
    )
    return connection.execute("SELECT * FROM node_runs").fetchone()


def test_a_node_run_returns_its_recorded_resolution_and_null_without_one():
    record = {
        "regions": [{"source": "prompt", "region": 1, "branch": "if", "kept": True}],
        "substitutions": [{"source": "prompt", "setting": "mode", "value": "strict"}],
    }

    assert _node_run_row_to_dict(_row(json.dumps(record)))["prompt_resolution"] == record
    assert _node_run_row_to_dict(_row(None))["prompt_resolution"] is None
