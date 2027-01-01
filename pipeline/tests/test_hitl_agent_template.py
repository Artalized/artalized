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
"""Structural tests for the fixed-shape HITL agent workflow template.

The template pins the agent-side contract for every HITL agent, so the properties
that make it a contract are asserted mechanically rather than trusted to review:

- the three sections exist exactly once each, in the fixed order;
- the two fixed segments name the concrete MCP calls for every input and every
  dialogue-loop step, and describe only behaviour the platform actually has --
  `contract.json` is not inlined into the prompt, an accepted draft is not
  promoted into the node's output, and a per-key input value with no `${...}`
  token is a literal rather than a registration error;
- neither file reasserts one of the exhaustive claims about platform behaviour
  that repeated review rounds had to remove (`UNSUPPORTED_ABSOLUTE_CLAIMS`),
  and the qualified replacements are pinned so a rewrite cannot silently drop
  them;
- the author-supplied middle section names no MCP call and no wire message, so
  the contract lives in exactly one place;
- the file is inert -- no include or expansion markers, and pack discovery does
  not treat `_templates/` as a deployable pack;
- a node that adopts the template reproduces both fixed segments byte for byte.
"""

from pathlib import Path

import pytest

from artalized_pipeline.deploy import list_packs

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATE_PATH = REPO_ROOT / "packs" / "_templates" / "hitl-agent.workflow.md"
CHAT_CONTEXT_PATH = REPO_ROOT / "packs" / "artalized" / "nodes" / "chat" / "context.md"

INPUT_BEGIN = "<!-- BEGIN FIXED: MCP INPUT SEGMENT -- copy verbatim, do not edit -->"
INPUT_END = "<!-- END FIXED: MCP INPUT SEGMENT -->"
LOGIC_BEGIN = "<!-- BEGIN AUTHOR-SUPPLIED: AGENT LOGIC -- the only section you write -->"
LOGIC_END = "<!-- END AUTHOR-SUPPLIED: AGENT LOGIC -->"
OUTPUT_BEGIN = "<!-- BEGIN FIXED: MCP OUTPUT SEGMENT -- copy verbatim, do not edit -->"
OUTPUT_END = "<!-- END FIXED: MCP OUTPUT SEGMENT -->"

ORDERED_MARKERS = [
    INPUT_BEGIN,
    INPUT_END,
    LOGIC_BEGIN,
    LOGIC_END,
    OUTPUT_BEGIN,
    OUTPUT_END,
]

# Every tool the Artalized MCP server advertises. The middle section must name none
# of them: an MCP call there is a second copy of the contract, free to drift.
MCP_TOOL_NAMES = [
    "read_input",
    "write_output",
    "write_draft",
    "human_input",
    "signal_confidence",
    "write_feedback_item",
]

# HITL wire messages. Same rule -- dialogue-loop control flow belongs to the fixed
# output segment only.
HITL_WIRE_MESSAGES = [
    "hitl.respond.message",
    "hitl.respond.accept",
    "hitl.request",
]

# Markers that would make the file anything other than static text: mustache and
# Jinja expansion, and the include directives used elsewhere in the toolchain.
EXPANSION_MARKERS = ["{{", "}}", "{%", "%}", "@include", "!include", "<!-- include:"]

# Exhaustive claims the fixed segments once made about platform behaviour that the
# code does not implement. Each entry is paired with the source of truth that
# refutes it, so a rewrite that reintroduces the phrasing fails here rather than in
# a review round. The fixed segments state what the agent may rely on; asserting
# what the platform exclusively does or never does is what keeps going wrong.
UNSUPPORTED_ABSOLUTE_CLAIMS = [
    # `runner._build_llm_command` also inlines `pipeline_context`, `inline_prompt`,
    # `additional_context` and the interactive directive.
    "the one piece of static configuration that reaches you",
    # `write_draft` returns "Draft persisted for node_run_id=<id>".
    "there is no call that hands you your own",
    # No tool declares the parameter; passing one is ignored, not rejected.
    "no tool accepts one",
    # Pipeline context, inline prompt and additional context can name them too.
    "it is the only place your declared outputs can reach you",
    "the one region of this file that reaches you",
    # `_handle_hitl_respond_accept` joins only agent-thread messages created at or
    # after the item; and `_close_open_hitl_turns_for_run` resolves on cancel.
    "Everything the human says reaches you",
    "returns only when the human issues the finalising accept",
    # `_resolve_node_output` falls back to the implicit `output` channel, so the
    # node's raw result blob remains referenceable whatever `write_output` wrote.
    "exactly what you write in this step, and nothing else",
    "produces no value a downstream node can consume",
    # `validate_outputs` raises for a missing REQUIRED key only.
    "the commit step will fail validation for it",
    # `_handle_runs_cancel` terminates the pipeline subprocess before
    # `_close_open_hitl_turns_for_run` runs, and `_tool_human_input` raises once
    # `_shutdown` is set -- cancellation is never delivered as a return value, so
    # the segments describe no cancellation handling at all.
    "Cancelling the run also resolves an open turn",
    "treat that ending the same way as an accept",
    "it ends only when the human responds or the run is cancelled",
    # `_validate_input_map_refs` runs under `validate_pipeline_startup`, which
    # `run_pipeline` calls first, so an unrecognised scope refuses the run before
    # any node executes. The segment states no failure timing either way.
    "fails to resolve when the node runs",
]


def _segment(text: str, begin: str, end: str) -> str:
    """Return the region between *begin* and *end*, markers included."""
    start_index = text.index(begin)
    end_index = text.index(end) + len(end)
    return text[start_index:end_index]


def _flatten(text: str) -> str:
    """Collapse runs of whitespace so prose assertions survive line rewrapping."""
    return " ".join(text.split())


@pytest.fixture(scope="module")
def template_text() -> str:
    return TEMPLATE_PATH.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def chat_text() -> str:
    return CHAT_CONTEXT_PATH.read_text(encoding="utf-8")


class TestTemplateStructure:
    def test_template_file_exists(self) -> None:
        assert TEMPLATE_PATH.is_file()

    def test_each_marker_appears_exactly_once(self, template_text: str) -> None:
        for marker in ORDERED_MARKERS:
            assert template_text.count(marker) == 1, f"marker not unique: {marker}"

    def test_sections_appear_in_the_fixed_order(self, template_text: str) -> None:
        positions = [template_text.index(marker) for marker in ORDERED_MARKERS]

        assert positions == sorted(positions)

    def test_section_headings_present(self, template_text: str) -> None:
        assert "## MCP Input Segment" in template_text
        assert "## Agent Logic" in template_text
        assert "## MCP Output Segment" in template_text


class TestInputSegment:
    """The MCP Input segment enumerates every read as an explicit call."""

    @pytest.fixture(scope="class")
    def segment(self, template_text: str) -> str:
        return _segment(template_text, INPUT_BEGIN, INPUT_END)

    def test_names_the_node_run_identity_contract(self, segment: str) -> None:
        assert "ARTALIZED_RUN_ID" in segment
        assert "ARTALIZED_NODE_ID" in segment
        assert "node_run_id" in segment

    def test_names_read_input_for_declared_map_form_inputs(self, segment: str) -> None:
        assert 'read_input(name="' in segment
        assert "${nodes." in segment
        assert "${pipeline." in segment
        assert "${item." in segment

    def test_states_the_fan_out_alias_reference_form(self, segment: str) -> None:
        """The alias scope is a real fourth form, so the dialect must name it."""
        assert "${<alias>.<key>}" in segment
        assert "as:" in segment

    def test_distinguishes_the_rejected_form_from_the_literal_fallthrough(
        self, segment: str
    ) -> None:
        """Only the whole-value string form is rejected; a per-key literal is not."""
        flat = _flatten(segment)

        assert "where `input:` is a bare string rather than a map, is rejected" in flat
        assert "carries no `${...}` token is taken as a literal" in flat

    def test_states_which_static_config_is_inlined_and_which_is_not(self, segment: str) -> None:
        """The engine inlines `context.md`; it never inlines `contract.json`."""
        flat = _flatten(segment)

        assert "inlines it into your prompt" in flat
        assert "it is not inlined into your prompt and no MCP call returns it" in flat

    def test_names_the_other_prompt_parts_the_engine_inlines(self, segment: str) -> None:
        """`_build_llm_command` inlines four more static parts besides this file."""
        flat = _flatten(segment)

        assert "It is not necessarily your whole prompt" in flat
        for part in ("`context:`", "`prompt:`", "`additional_context:`"):
            assert part in flat, f"unlisted inlined prompt part: {part}"
        assert "standard directive for interactive nodes" in flat

    def test_names_human_input_as_the_conversation_source(self, segment: str) -> None:
        assert "human_input" in segment
        assert "side-channel" in segment


class TestOutputSegment:
    """The MCP Output segment names a concrete call for every loop step."""

    @pytest.fixture(scope="class")
    def segment(self, template_text: str) -> str:
        return _segment(template_text, OUTPUT_BEGIN, OUTPUT_END)

    def test_names_every_loop_step_call(self, segment: str) -> None:
        for call in ("write_draft", "human_input", "write_output"):
            assert call in segment, f"missing loop-step call: {call}"

    def test_names_both_respond_message_types(self, segment: str) -> None:
        assert "hitl.respond.message" in segment
        assert "hitl.respond.accept" in segment

    def test_loop_steps_appear_in_contract_order(self, segment: str) -> None:
        draft_index = segment.index("write_draft")
        request_index = segment.index("human_input")
        accept_index = segment.index("hitl.respond.accept")
        commit_index = segment.index("write_output")

        assert draft_index < request_index < accept_index < commit_index

    def test_declares_the_three_draft_variants(self, segment: str) -> None:
        for variant in ('type="variables"', 'type="file"', 'type="json_blob"'):
            assert variant in segment

    def test_commit_step_denies_draft_promotion(self, segment: str) -> None:
        """A draft is review-only state; nothing moves it into the node's output."""
        flat = _flatten(segment)

        assert "nothing promotes it into the node's output" in flat
        assert (
            "A value becomes one of your node's declared outputs only by being written "
            "in this step" in flat
        )

    def test_commit_step_qualifies_which_unwritten_key_fails_validation(self, segment: str) -> None:
        """`validate_outputs` raises for a missing REQUIRED key only."""
        flat = _flatten(segment)

        assert "a required key you never wrote fails validation" in flat
        assert (
            "an optional key you never wrote fails nothing and simply carries no value "
            "downstream" in flat
        )

    def test_commit_step_warns_that_the_implicit_output_channel_still_resolves(
        self, segment: str
    ) -> None:
        """A node with no declared outputs is still referenceable via `.output`."""
        flat = _flatten(segment)

        assert "implicit `output` channel" in flat
        assert "raw text your invocation happened to end with" in flat

    def test_commit_step_requires_writing_outputs_that_repeat_the_draft(self, segment: str) -> None:
        """Because there is no promotion, a repeated value must still be written."""
        flat = _flatten(segment)

        assert (
            "write each one now, even when the value is identical to what you last "
            "published as the draft" in flat
        )

    def test_commit_step_sources_declared_keys_from_the_manifest(self, segment: str) -> None:
        """The contract never reaches the agent, so the keys come from the manifest."""
        flat = _flatten(segment)

        assert "Write every output key the injected I/O manifest marks required" in flat


class TestAgentLogicSectionIsFreeform:
    """The middle section carries guidance only -- no I/O, no control flow."""

    @pytest.fixture(scope="class")
    def segment(self, template_text: str) -> str:
        return _segment(template_text, LOGIC_BEGIN, LOGIC_END)

    def test_names_no_mcp_tool(self, segment: str) -> None:
        found = [name for name in MCP_TOOL_NAMES if name in segment]

        assert found == []

    def test_names_no_hitl_wire_message(self, segment: str) -> None:
        found = [name for name in HITL_WIRE_MESSAGES if name in segment]

        assert found == []

    def test_carries_the_three_author_guidance_topics(self, segment: str) -> None:
        lowered = segment.lower()

        assert "reasoning over the inputs" in lowered
        assert "drafting strategy" in lowered
        assert "revision strategy" in lowered


class TestSegmentsClaimNoUnsupportedPlatformBehaviour:
    """No region of either file may reassert a claim the platform does not honour."""

    @pytest.mark.parametrize("path", [TEMPLATE_PATH, CHAT_CONTEXT_PATH])
    def test_no_unsupported_absolute_claim_is_reintroduced(self, path: Path) -> None:
        flat = _flatten(path.read_text(encoding="utf-8"))
        found = [claim for claim in UNSUPPORTED_ABSOLUTE_CLAIMS if claim in flat]

        assert found == [], f"{path.name} reasserts unsupported claims: {found}"

    def test_the_dialogue_turn_states_only_the_endings_the_agent_observes(
        self, template_text: str
    ) -> None:
        """Two observable endings: the accept's return value, or a tool error.

        The error ending is scoped: the MCP dispatch converts lock contention into a
        structured `state_store_busy` envelope so the call can be retried, so only a
        non-retryable error ends the node. Cancellation is neither ending -- it tears
        the MCP server down rather than returning -- so the segment must describe no
        cancellation handling at all.
        """
        segment = _segment(template_text, OUTPUT_BEGIN, OUTPUT_END)
        flat = _flatten(segment)

        assert "returns once — on the human's finalising accept" in flat
        assert "If the call returns an error instead" in flat
        assert (
            "a structured `state_store_busy` error is transient, so call `human_input` "
            "again with the same prompt" in flat
        )
        assert "Any other error ends your work on this node" in flat
        assert "cancel" not in segment.lower()

    def test_the_turn_ending_rule_is_scoped_to_a_normal_return(self, template_text: str) -> None:
        """The two-endings rule cannot read as absolute, or it contradicts the error path."""
        flat = _flatten(_segment(template_text, OUTPUT_BEGIN, OUTPUT_END))

        assert (
            "Whenever `human_input` returns normally, your turn must end in exactly one "
            "of two things" in flat
        )
        assert "Every turn you take must end in" not in flat

    def test_input_segment_names_the_reference_scopes_without_a_failure_timing_claim(
        self, template_text: str
    ) -> None:
        """The dialect is stated; where an unrecognised scope fails is not the agent's concern."""
        flat = _flatten(_segment(template_text, INPUT_BEGIN, INPUT_END))

        assert "A reference is a `${...}` token naming one of" in flat
        assert "fails to resolve" not in flat


class TestTemplateIsStaticText:
    def test_carries_no_expansion_or_include_markers(self, template_text: str) -> None:
        found = [marker for marker in EXPANSION_MARKERS if marker in template_text]

        assert found == []

    def test_templates_directory_is_not_a_deployable_pack(self) -> None:
        assert "_templates" not in list_packs(REPO_ROOT)

    def test_no_build_manifest_references_the_template(self) -> None:
        referencing = [
            path
            for path in REPO_ROOT.rglob("pyproject.toml")
            if ".venv" not in path.parts and "hitl-agent.workflow" in path.read_text()
        ]

        assert referencing == []


class TestChatNodeAdoptsTheTemplate:
    """The canonical demo agent node reproduces both fixed segments verbatim."""

    def test_input_segment_matches_the_template_byte_for_byte(
        self, template_text: str, chat_text: str
    ) -> None:
        expected = _segment(template_text, INPUT_BEGIN, INPUT_END)
        actual = _segment(chat_text, INPUT_BEGIN, INPUT_END)

        assert actual == expected

    def test_output_segment_matches_the_template_byte_for_byte(
        self, template_text: str, chat_text: str
    ) -> None:
        expected = _segment(template_text, OUTPUT_BEGIN, OUTPUT_END)
        actual = _segment(chat_text, OUTPUT_BEGIN, OUTPUT_END)

        assert actual == expected

    def test_sections_appear_in_the_fixed_order(self, chat_text: str) -> None:
        positions = [chat_text.index(marker) for marker in ORDERED_MARKERS]

        assert positions == sorted(positions)

    def test_agent_logic_is_node_specific_and_call_free(self, chat_text: str) -> None:
        segment = _segment(chat_text, LOGIC_BEGIN, LOGIC_END)

        assert "`text`" in segment
        assert [name for name in MCP_TOOL_NAMES if name in segment] == []
        assert [name for name in HITL_WIRE_MESSAGES if name in segment] == []
