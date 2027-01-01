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

import dataclasses

import pytest

from artalized_server.prompt_assembly import AllowedPromptSources, assemble_agent_prompt

# ---------------------------------------------------------------------------
# AC-001 (structural assertion): prompt assembly boundary
# ---------------------------------------------------------------------------


class TestAllowedPromptSourcesBoundary:
    """Verify the structural enforcement: AllowedPromptSources has no side-channel field."""

    def test_no_side_channel_field(self):
        field_names = {f.name for f in dataclasses.fields(AllowedPromptSources)}
        disallowed = {
            name for name in field_names if "side_channel" in name or "side-channel" in name
        }
        assert disallowed == set(), (
            f"AllowedPromptSources must not contain side-channel fields; found: {disallowed}"
        )

    def test_allowed_fields_are_exact(self):
        expected = {
            "agent_thread_messages",
            "contract_schema",
            "pipeline_context",
            "additional_context",
            "predecessor_output",
        }
        actual = {f.name for f in dataclasses.fields(AllowedPromptSources)}
        assert actual == expected, (
            f"AllowedPromptSources field set changed — review security boundary. "
            f"Expected: {expected}. Got: {actual}."
        )

    def test_sentinel_not_in_empty_assembly(self):
        sentinel = "SIDE_CHANNEL_SENTINEL_DO_NOT_PASS"
        result = assemble_agent_prompt(AllowedPromptSources())
        assert sentinel not in result

    def test_assemble_does_not_accept_kwargs_outside_dataclass(self):
        with pytest.raises(TypeError):
            assemble_agent_prompt(AllowedPromptSources(side_channel_text="forbidden"))  # type: ignore[call-arg]


class TestAssembleAgentPrompt:
    """Verify correct prompt assembly from each allowed source."""

    def test_empty_sources_returns_empty_string(self):
        assert assemble_agent_prompt(AllowedPromptSources()) == ""

    def test_pipeline_context_only(self):
        sources = AllowedPromptSources(pipeline_context="pipeline context here")
        assert assemble_agent_prompt(sources) == "pipeline context here"

    def test_additional_context_only(self):
        sources = AllowedPromptSources(additional_context="extra instructions")
        assert assemble_agent_prompt(sources) == "extra instructions"

    def test_agent_thread_messages_only(self):
        sources = AllowedPromptSources(agent_thread_messages=["msg1", "msg2"])
        result = assemble_agent_prompt(sources)
        assert "msg1" in result
        assert "msg2" in result

    def test_predecessor_output_only(self):
        sources = AllowedPromptSources(predecessor_output="prior node output")
        assert assemble_agent_prompt(sources) == "prior node output"

    def test_all_sources_combined(self):
        sources = AllowedPromptSources(
            agent_thread_messages=["user: do the thing"],
            pipeline_context="pipeline level context",
            additional_context="node level instructions",
            predecessor_output="prior output",
        )
        result = assemble_agent_prompt(sources)
        assert "pipeline level context" in result
        assert "node level instructions" in result
        assert "user: do the thing" in result
        assert "prior output" in result

    def test_pipeline_context_appears_before_additional_context(self):
        sources = AllowedPromptSources(
            pipeline_context="FIRST",
            additional_context="SECOND",
        )
        result = assemble_agent_prompt(sources)
        assert result.index("FIRST") < result.index("SECOND")

    def test_empty_agent_thread_messages_skipped(self):
        sources = AllowedPromptSources(
            agent_thread_messages=["", "real message", ""],
            additional_context="ctx",
        )
        result = assemble_agent_prompt(sources)
        assert "real message" in result
        assert result.count("\n\n") == 1  # ctx + real message, no blank parts

    def test_none_sources_excluded_from_output(self):
        sources = AllowedPromptSources(
            pipeline_context=None,
            additional_context="only this",
            predecessor_output=None,
        )
        assert assemble_agent_prompt(sources) == "only this"

    def test_contract_schema_not_included_in_prompt(self):
        # contract_schema is metadata-only; it is NOT injected into the prompt text.
        # This test verifies the field exists (for type-checking) but is not assembled.
        sources = AllowedPromptSources(
            contract_schema='{"type": "object"}',
            additional_context="the prompt",
        )
        result = assemble_agent_prompt(sources)
        assert '{"type": "object"}' not in result
        assert result == "the prompt"
