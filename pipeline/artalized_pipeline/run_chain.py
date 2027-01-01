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

"""The chain of attempts a run belongs to (REQ-PIPELINE-134).

A run row names the run it continues or retries in `parent_run_id`, and so does a
run a watch or an edge started. The chain is the part of that lineage that is one
unit of work attempted again: the same pipeline, and either a continuation or the
same trigger source (a run-level retry copies its parent's). This module is the
one place that rule lives; the server's forward walk (which run continues this
one) and backward walks (the attempt chain of `runs.get`, the kept session
stores, the audit's prior attempts) ask it, and so does the engine's spend cap.

A run row is a `sqlite3.Row` or the dict `RunMonitorStore.get_run_raw` returns; a
continuation is marked `is_continuation` on the first and `continuation_of` on
the second.
"""

from collections.abc import Callable, Mapping
from typing import Any


def _is_continuation(run: Mapping[str, Any] | Any) -> bool:
    keys = run.keys()
    marked = False
    if "is_continuation" in keys:
        marked = bool(run["is_continuation"])
    elif "continuation_of" in keys:
        marked = bool(run["continuation_of"])
    return marked


def continues_chain(parent: Any, child: Any) -> bool:
    """Whether *child* is a later attempt of the chain *parent* belongs to."""
    return parent["pipeline_id"] == child["pipeline_id"] and (
        _is_continuation(child) or parent["trigger_source"] == child["trigger_source"]
    )


def earlier_attempts(run: Any, get_run: Callable[[str], Any | None]) -> list[Any]:
    """Return the runs *run* is a later attempt of, nearest first, without *run* itself.

    *get_run* returns a run row by id, or `None` when there is none.
    """
    attempts: list[Any] = []
    seen = {run["id"]}
    current = run
    while current["parent_run_id"] and current["parent_run_id"] not in seen:
        parent = get_run(current["parent_run_id"])
        if parent is None or not continues_chain(parent, current):
            break
        seen.add(parent["id"])
        attempts.append(parent)
        current = parent
    return attempts
