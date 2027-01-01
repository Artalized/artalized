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

"""Current names of node types that were renamed after runs had recorded them.

Stored rows keep the name they were written with; every reader that hands a stored
node type to a client translates it here, so a client only knows the current names.
That includes the type named inside a node run's stored JSON. The ledger's
`invocation_kind` is a separate vocabulary and is not translated.
"""

import json

_RENAMED_NODE_TYPES: dict[str, str] = {"logic": "agent_router"}


def current_node_type(stored: str | None) -> str | None:
    """Return the current name of a stored node type; an unrenamed one is unchanged."""
    return stored if stored is None else _RENAMED_NODE_TYPES.get(stored, stored)


def with_current_node_type_names(node_run: dict) -> dict:
    """Translate every node type a node run names, in place.

    The row's own `node_type` when it is selected; inside the JSON, `output_detail` names it
    as `kind` and `failure_diagnostic` as `node_type`. Call it after
    blob references are resolved. A value that names no renamed type keeps its stored text.
    """
    if "node_type" in node_run:
        node_run["node_type"] = current_node_type(node_run["node_type"])
    for field_name, type_key in (("output_detail", "kind"), ("failure_diagnostic", "node_type")):
        node_run[field_name] = _translated_json(node_run.get(field_name), type_key)
    return node_run


def _translated_json(stored: str | None, type_key: str) -> str | None:
    # The substring test spares parsing a large detail that cannot hold an old name.
    if not stored or not any(f'"{old_name}"' in stored for old_name in _RENAMED_NODE_TYPES):
        return stored
    try:
        payload = json.loads(stored)
    except ValueError:
        return stored
    translated = stored
    if isinstance(payload, dict) and payload.get(type_key) in _RENAMED_NODE_TYPES:
        payload[type_key] = current_node_type(payload[type_key])
        translated = json.dumps(payload)
    return translated
