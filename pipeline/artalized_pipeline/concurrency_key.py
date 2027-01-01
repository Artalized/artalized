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

"""What a start node's `concurrency_key` refuses, and when (REQ-PIPELINE-140).

The key is declared by a start node, resolved from the run's inputs at launch and
stored on the run row. A run holds it exactly while it is `running` or `paused`, so
no lock store and no release step exist: the lane's cap counts the rows of the key.
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Mapping

CONCURRENCY_KEY_HELD_CODE = "concurrency_key_held"

_REFERENCE_RE = re.compile(r"\$\{([^}]*)\}")
_INPUT_SCOPE = "pipeline."


class ConcurrencyKeyRefusal(Exception):
    """A launch refused because of the pipeline's concurrency key; no run row exists."""


class ConcurrencyKeyHeld(ConcurrencyKeyRefusal):
    """The launch's key is at the lane's cap and the lane drops such a launch."""

    def __init__(self, concurrency_key: str, holding_run_id: str) -> None:
        self.concurrency_key = concurrency_key
        self.holding_run_id = holding_run_id
        super().__init__(f"concurrency key '{concurrency_key}' is held by run {holding_run_id}")


class ConcurrencyKeyEmpty(ConcurrencyKeyRefusal):
    """An input the key interpolates has no value, so the launch names no key."""

    def __init__(self, input_id: str) -> None:
        self.input_id = input_id
        super().__init__(
            f"input '{input_id}' is empty, so the pipeline's concurrency key cannot be resolved"
        )


def declaration_errors(node_id: str, template: str, declared_inputs: Collection[str]) -> list[str]:
    """Return why *template* references anything other than a declared run input."""
    errors = [
        f"node '{node_id}': 'concurrency_key' may only reference declared inputs "
        f"(${{pipeline.<input_id>}}); got '${{{reference}}}'"
        for reference in _REFERENCE_RE.findall(template)
        if not (
            reference.startswith(_INPUT_SCOPE)
            and reference.removeprefix(_INPUT_SCOPE) in declared_inputs
        )
    ]
    if "${" in _REFERENCE_RE.sub("", template):
        errors.append(f"node '{node_id}': 'concurrency_key' has an unterminated '${{' reference")
    return errors


def run_inputs(trigger_metadata: str | None) -> dict:
    """Return the inputs a run's ``trigger_metadata`` records, or an empty map."""
    try:
        recorded = json.loads(trigger_metadata) if trigger_metadata else {}
    except ValueError:
        recorded = {}
    return recorded if isinstance(recorded, dict) else {}


def resolve_concurrency_key(
    template: str, inputs: Mapping[str, object], defaults: Mapping[str, object]
) -> str:
    """Resolve *template* against the run's *inputs*, over the declared input *defaults*.

    Raises:
        ConcurrencyKeyEmpty: a referenced input has no value; the literal text
            around it would otherwise become one key shared by every such launch.
    """

    def _value_of(reference: re.Match[str]) -> str:
        input_id = reference.group(1).removeprefix(_INPUT_SCOPE)
        value = inputs.get(input_id, defaults.get(input_id))
        text = "" if value is None else str(value)
        if not text.strip():
            raise ConcurrencyKeyEmpty(input_id)
        return text

    return _REFERENCE_RE.sub(_value_of, template)
