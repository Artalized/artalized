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

from dataclasses import dataclass, field


@dataclass
class AllowedPromptSources:
    """Exhaustive enumeration of inputs the prompt assembler may read.

    This dataclass is the explicit allow-list for what reaches the agent
    prompt. The prompt assembly function accepts only an instance of this type,
    so a new input can only be introduced by adding a field here.

    Allowed sources:
      (a) agent_thread_messages  — active node's single thread (REQ-UI-050)
      (b) contract_schema        — node contract schema string (REQ-PLATFORM-001)
      (c) pipeline_context       — pipeline-scoped context file (REQ-PIPELINE-011)
      (d) additional_context     — node YAML additional_context field
      (e) predecessor_output     — prior-node output in shared-context mode (REQ-PIPELINE-001/011)

    Any addition of a new source MUST be a field here, reviewed as a
    deliberate change to the prompt-input surface.
    """

    agent_thread_messages: list[str] = field(default_factory=list)
    contract_schema: str | None = None
    pipeline_context: str | None = None
    additional_context: str | None = None
    predecessor_output: str | None = None


def assemble_agent_prompt(sources: AllowedPromptSources) -> str:
    """Build the agent prompt from the explicitly-allowed source set.

    This is the only sanctioned prompt-assembly path on the server side.
    Its signature accepts only :class:`AllowedPromptSources`. The assembled
    string is safe to pass to the agent CLI.

    Assembly order matches the pipeline runner's convention:
      pipeline_context -> additional_context -> agent_thread_messages -> predecessor_output

    Args:
        sources: The allowed prompt inputs for this node invocation.

    Returns:
        Assembled prompt string, parts joined by double newlines.
        Returns an empty string when all sources are absent or empty.
    """
    parts: list[str] = []

    if sources.pipeline_context:
        parts.append(sources.pipeline_context)
    if sources.additional_context:
        parts.append(sources.additional_context)
    for msg in sources.agent_thread_messages:
        if msg:
            parts.append(msg)
    if sources.predecessor_output:
        parts.append(sources.predecessor_output)

    return "\n\n".join(parts)
