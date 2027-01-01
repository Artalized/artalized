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

"""The evidence one agent invocation leaves behind (REQ-PIPELINE-111).

``_stream_agent_json`` captures everything the ledger writer later derives
from -- the argv, the prompt and instruction text the engine itself supplied,
the session ids and the raw stream -- into one frozen record, so prefix
composition, usage scoping and transcript storage can each consume it without
widening the call signatures between them.
"""

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

# Inputs whose key matches are secret-bound: the variable store carries no
# marker, so they are recognised by name. Shared with the server's node history
# so both mask the same inputs.
SECRET_KEY_PATTERN = re.compile(r"secret|token|password|passwd|api[_-]?key|credential", re.I)

_PROMPT_FLAG = "-p"


def secret_values(inputs: "dict[str, str] | None") -> tuple[str, ...]:
    """Return the non-empty values of every secret-bound input."""
    if not inputs:
        return ()
    return tuple(
        str(value) for key, value in inputs.items() if value and SECRET_KEY_PATTERN.search(key)
    )


def node_prompt_of(command: Sequence[str]) -> str | None:
    """Return the prompt argument (the one after ``-p``) of an agent command."""
    prompt: str | None = None
    for index, token in enumerate(command[:-1]):
        if token == _PROMPT_FLAG:
            prompt = command[index + 1]
            break
    return prompt


@dataclass(frozen=True)
class InvocationEvidence:
    """What one completed agent invocation attempt observed and was given."""

    command: tuple[str, ...]
    node_prompt: str | None
    instructions_text: str | None
    resumed_session_id: str | None
    session_id: str | None
    stdout: str
    stderr: str
    isolate: bool
    exec_cwd: Path | None
    secret_values: tuple[str, ...] = ()
    instruction_sources: tuple[dict, ...] = ()
