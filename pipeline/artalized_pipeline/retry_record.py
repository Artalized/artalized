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

"""The stored record of the retries of a run: its keys and its format.

The used retries are recorded for every deciding node, the attempts only for a fan-out branch.
The engine writes the record while a run goes on, and a continuation reads it back from its
source run. Both go through this module, so the keys and the format are defined once.
"""

import json
from dataclasses import dataclass, field

from .state import SQLiteStateStore

# Variable key that records, in the scope `_retries_used_scope` names, how many retries a
# deciding node used. The attempt number cannot give that count: it also rises with a retry
# around or inside the retried part.
_RETRIES_USED_KEY = "used"

# Variable key in the scope `branch_attempts_scope` names that says its records were dropped
# because the fan-out runs again. Without it, a missing record on a branch that already ran
# means that a platform version without these records ran it.
BRANCH_FRESH_ROUND_KEY = "fresh_round"


def branch_key_prefix(fanout_key: str, index: int) -> str:
    """The prefix that qualifies a storage key with one branch of a fan-out."""
    return f"{fanout_key}.branches.{index}.nodes."


def _retries_used_scope(node_key: str) -> str:
    """The variable scope of a deciding node's retry record.

    Inside a fan-out branch *node_key* is the storage key qualified with that branch.
    """
    return f"nodes.{node_key}.retry"


def read_retries_used(state: SQLiteStateStore, variable_scope: str, node_key: str) -> int | None:
    """Return the retries the deciding node *node_key* used, `None` without a record."""
    used = state.get_variable(variable_scope, _retries_used_scope(node_key), _RETRIES_USED_KEY)
    return None if used is None else int(used)


def store_retries_used(
    state: SQLiteStateStore, variable_scope: str, node_key: str, used: int
) -> None:
    state.set_variable(
        variable_scope, _retries_used_scope(node_key), _RETRIES_USED_KEY, str(used), "number"
    )


def clear_retries_used(state: SQLiteStateStore, variable_scope: str, node_key: str) -> None:
    state.clear_scope(variable_scope, _retries_used_scope(node_key))


def branch_attempts_scope(qualified_fanout_key: str) -> str:
    """The variable scope holding, per branch index, the attempts that branch has reached.

    A record exists from a branch's first step until something repeats its fan-out, so a
    resumed run finds it and a fresh round does not.
    """
    return f"nodes.{qualified_fanout_key}.branch_attempts"


@dataclass
class BranchAttempts:
    """The attempt each node of one fan-out branch is at; owned by that branch alone.

    A node without an entry in `by_node` is at `first`, the attempt the branch started with.
    """

    first: int
    by_node: dict[str, int] = field(default_factory=dict)

    def of(self, node_id: str) -> int:
        return self.by_node.get(node_id, self.first)

    def to_json(self) -> str:
        return json.dumps({"first": self.first, "by_node": self.by_node})

    @classmethod
    def from_json(cls, stored: str) -> "BranchAttempts":
        record = json.loads(stored)
        return cls(first=record["first"], by_node=record["by_node"])
