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

"""The ledger's per-call-node cost roll-up (REQ-PIPELINE-126 AC-006).

A ``pipeline`` node calls a child pipeline that runs under the parent's run row, so
the child's ``node_runs`` carry the parent's ``run_id`` and a ``variable_scope``
nested under the call node's: ``<call scope>/<call node id>`` (plus
``#attempt<N>`` for a retried call, and ``/<callee's own call node>`` for a call
inside the callee). The ``node_run_usage`` ledger records one row per invocation
under the child node's own id, so by itself it cannot say what a call cost.

:func:`query_call_node_usage` reports, per call node run, the turns, tokens and cost
of every node run of the child pipelines it ran, at any depth. Every reader of the
ledger -- the parity tool, the server, an operator -- asks this one query, which
reads the append-only ledger and stores nothing of its own, so it can never
disagree with it and no schema object has to be kept in step across the two
writers of the database.

``sub_run_depth`` is the call node's own depth, so a reader that wants each cost once
takes the rows of depth ``0``: they hold the nested calls' figures inside their own.
"""

import sqlite3

#: The scope-segment suffix of a retried call (``ids.ATTEMPT_SCOPE_SEPARATOR``).
_ATTEMPT_SEPARATOR = "#attempt"

_PREFIX = "(call.variable_scope || '/' || call.node_id)"

_DESCENDANTS = f"""
descendants AS (
    SELECT call.id AS call_node_run_id, child.id AS child_node_run_id
    FROM node_runs AS call
    JOIN node_runs AS child
      ON child.run_id = call.run_id
     AND child.id <> call.id
     AND child.variable_scope IS NOT NULL
     AND call.variable_scope IS NOT NULL
     AND (
          child.variable_scope = {_PREFIX}
       OR substr(child.variable_scope, 1, length({_PREFIX}) + 1) = {_PREFIX} || '/'
       OR substr(child.variable_scope, 1, length({_PREFIX}) + {len(_ATTEMPT_SEPARATOR)})
            = {_PREFIX} || '{_ATTEMPT_SEPARATOR}'
     )
    WHERE call.run_id = :run_id
)
"""

_USAGE_SUMS = ",\n".join(
    f"    SUM(u.{column}) AS {column}"
    for column in (
        "usage_input_tokens",
        "usage_output_tokens",
        "usage_cache_creation_tokens",
        "usage_cache_read_tokens",
        "usage_thinking_tokens",
        "reported_cost",
    )
)

_QUERY = f"""
WITH {_DESCENDANTS},
usage AS (
    SELECT d.call_node_run_id AS call_node_run_id,
           COUNT(u.id) AS invocations,
{_USAGE_SUMS},
           CASE WHEN COUNT(DISTINCT u.served_model) = 1 THEN MIN(u.served_model) END AS served_model
    FROM descendants AS d
    LEFT JOIN node_run_usage AS u ON u.node_run_id = d.child_node_run_id
    GROUP BY d.call_node_run_id
),
turns AS (
    SELECT d.call_node_run_id AS call_node_run_id, COUNT(t.id) AS turns
    FROM descendants AS d
    LEFT JOIN node_run_turns AS t ON t.node_run_id = d.child_node_run_id
    GROUP BY d.call_node_run_id
),
children AS (
    SELECT call_node_run_id, COUNT(*) AS child_node_runs
    FROM descendants
    GROUP BY call_node_run_id
)
SELECT call.id AS call_node_run_id,
       call.run_id AS run_id,
       call.node_id AS node_id,
       call.short_id AS short_id,
       call.sub_run_depth AS sub_run_depth,
       children.child_node_runs AS child_node_runs,
       turns.turns AS turns,
       usage.invocations AS invocations,
       usage.usage_input_tokens AS usage_input_tokens,
       usage.usage_output_tokens AS usage_output_tokens,
       usage.usage_cache_creation_tokens AS usage_cache_creation_tokens,
       usage.usage_cache_read_tokens AS usage_cache_read_tokens,
       usage.usage_thinking_tokens AS usage_thinking_tokens,
       usage.reported_cost AS reported_cost,
       usage.served_model AS served_model
FROM node_runs AS call
JOIN children ON children.call_node_run_id = call.id
JOIN turns ON turns.call_node_run_id = call.id
JOIN usage ON usage.call_node_run_id = call.id
ORDER BY call.start_timestamp, call.rowid
"""


_BY_MODEL_QUERY = f"""
WITH {_DESCENDANTS}
SELECT d.call_node_run_id AS call_node_run_id,
       u.served_model AS served_model,
       COUNT(u.id) AS invocations,
{_USAGE_SUMS}
FROM descendants AS d
JOIN node_run_usage AS u ON u.node_run_id = d.child_node_run_id
GROUP BY d.call_node_run_id, u.served_model
ORDER BY d.call_node_run_id, u.served_model
"""


def query_call_node_usage(connection: sqlite3.Connection, run_id: str) -> list[dict]:
    """Return, per call node run of ``run_id``, the usage of every node run it called.

    A call node run is a node run that has node runs of a child pipeline nested
    under its scope. Each row names the call (``call_node_run_id``, ``node_id``,
    ``short_id``, ``sub_run_depth``) and carries ``child_node_runs``, ``turns``
    (agent turns, from ``node_run_turns``), ``invocations`` (ledger rows), the
    summed token columns and ``reported_cost`` -- ``None`` where no child
    reported the figure, never ``0`` -- and ``served_model`` when every
    invocation ran on one model, else ``None``. ``by_model`` splits the same
    figures per served model (a model of ``None`` is an invocation that reported
    none), so a priced comparison keeps each model's own rate for a call that
    mixed models.
    """
    cursor = connection.execute(_QUERY, {"run_id": run_id})
    names = [column[0] for column in cursor.description]
    rows = [dict(zip(names, row)) for row in cursor.fetchall()]
    by_call: dict[str, list[dict]] = {row["call_node_run_id"]: [] for row in rows}
    model_cursor = connection.execute(_BY_MODEL_QUERY, {"run_id": run_id})
    model_names = [column[0] for column in model_cursor.description]
    for model_row in model_cursor.fetchall():
        entry = dict(zip(model_names, model_row))
        by_call[entry.pop("call_node_run_id")].append(entry)
    for row in rows:
        row["by_model"] = by_call[row["call_node_run_id"]]
    return rows
