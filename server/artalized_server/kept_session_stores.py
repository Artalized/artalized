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

"""Lifetime of the session stores kept for a continuation (REQ-PIPELINE-134 AC-005).

A run that ends `failed` or `cancelled` keeps its agent session stores under
`<config_root>/runs/<run_id>/` so a continuation can resume them. They are removed
when the chain of attempts ends `completed`, and when the source run's history is
pruned (its recorded outputs are gone, so nothing can be reused from it).
"""

import sqlite3
from collections.abc import Callable
from pathlib import Path

from artalized_pipeline.run_chain import earlier_attempts
from artalized_pipeline.run_session_store import remove_kept_session_store


def chain_run_ids(run_id: str, get_run: Callable[[str], dict | None]) -> list[str]:
    """Return *run_id* and every earlier attempt of its chain, newest first.

    The chain is the one `run_chain` defines. *get_run* returns a run row as a
    dict with `id`, `parent_run_id`, `pipeline_id`, `trigger_source` and, for a
    continuation, `continuation_of`.
    """
    current = get_run(run_id)
    earlier = earlier_attempts(current, get_run) if current is not None else []
    return [run_id, *(attempt["id"] for attempt in earlier)]


def remove_kept_stores_of_chain(
    run_id: str, workspace_path: str | Path, get_run: Callable[[str], dict | None]
) -> list[str]:
    """Remove the kept session store of *run_id* and of every earlier attempt; return the ids removed."""
    return [
        attempt_id
        for attempt_id in chain_run_ids(run_id, get_run)
        if remove_kept_session_store(workspace_path, attempt_id)
    ]


def remove_kept_store_of_pruned_run(db_path: Path, run_id: str) -> bool:
    """Remove the kept session store of a run whose history was pruned; `True` when one was there."""
    connection = sqlite3.connect(db_path)
    try:
        row = connection.execute(
            "SELECT p.workspace_path FROM runs r JOIN pipelines p ON p.id = r.pipeline_id "
            "WHERE r.id = ?",
            (run_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        row = None
    finally:
        connection.close()
    return remove_kept_session_store(row[0], run_id) if row is not None else False
