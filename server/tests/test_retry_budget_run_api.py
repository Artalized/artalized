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

"""The run API returns a setting-driven retry budget as the engine resolved it (REQ-PIPELINE-145)."""

import json
import sqlite3

from artalized_server.run_monitor import _retry_max_attempts, resolved_config_fields

BUDGET = {"setting": "orchestrator.max_iterations", "offset": 1, "value": "2", "max_attempts": 3}


def _row(resolved_config: dict) -> sqlite3.Row:
    connection = sqlite3.connect(":memory:")
    connection.row_factory = sqlite3.Row
    connection.execute("CREATE TABLE runs (resolved_config TEXT)")
    connection.execute("INSERT INTO runs VALUES (?)", (json.dumps(resolved_config),))
    return connection.execute("SELECT * FROM runs").fetchone()


def test_the_run_returns_each_resolved_budget_and_the_monitor_reads_the_number_from_it():
    fields = resolved_config_fields(_row({"retry_budgets": {"p": {"decide": BUDGET}}}))
    node_config = {"retry": {"max_attempts": {"setting": BUDGET["setting"], "offset": 1}}}

    assert fields == {"retry_budgets": {"p": {"decide": BUDGET}}}
    assert _retry_max_attempts(node_config, fields["retry_budgets"]["p"]["decide"]) == 3
    assert _retry_max_attempts(node_config) is None
    assert _retry_max_attempts({"retry": {"max_attempts": 2}}) == 2
