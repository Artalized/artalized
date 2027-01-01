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

"""Covers task-01 (REQ-EXTENSION-027 AC-001): the engine composes the two
fixed MCP segments around a node bundle's own text at dispatch, and the
engine's canonical asset stays byte-identical to the two regions the
author-facing template still quotes.
"""

from pathlib import Path

from artalized_pipeline.agent_mcp_segments import (
    FIXED_INPUT_SEGMENT,
    FIXED_NON_INTERACTIVE_OUTPUT_SEGMENT,
    FIXED_OUTPUT_SEGMENT,
    bundle_carries_fixed_segments,
    compose_bundle_context,
    select_input_delivery,
    select_node_mode,
    strip_fixed_segments,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_TEMPLATE_PATH = _REPO_ROOT / "packs" / "_templates" / "hitl-agent.workflow.md"


def _slice(text: str, begin_marker: str, end_marker: str) -> str:
    begin = text.index(begin_marker)
    end = text.index(end_marker) + len(end_marker)
    return text[begin:end]


def test_engine_asset_matches_template_regions_verbatim():
    """The engine asset and the author-facing template must stay one source.

    ``packs/_templates/hitl-agent.workflow.md`` still quotes both FIXED
    regions for authors previewing a full bundle. This test is the single
    source's enforcement: a hand-edit to either copy without the other fails
    here, naming the drift, rather than surfacing as a silent behavioural
    difference at dispatch time.
    """
    template_text = _TEMPLATE_PATH.read_text()
    template_input = _slice(
        template_text,
        "<!-- BEGIN FIXED: MCP INPUT SEGMENT",
        "<!-- END FIXED: MCP INPUT SEGMENT -->",
    )
    template_output = _slice(
        template_text,
        "<!-- BEGIN FIXED: MCP OUTPUT SEGMENT",
        "<!-- END FIXED: MCP OUTPUT SEGMENT -->",
    )
    assert FIXED_INPUT_SEGMENT == template_input
    assert FIXED_OUTPUT_SEGMENT == template_output


def test_segment_free_bundle_gains_both_segments_in_order():
    bundle = "## Agent Logic\n\nDo the thing.\n"
    composed = compose_bundle_context(bundle, interactive=True)
    selected_input_segment = select_node_mode(
        select_input_delivery(FIXED_INPUT_SEGMENT, interpolate_inputs=False), interactive=True
    )

    assert composed.index(selected_input_segment) < composed.index(bundle)
    assert composed.index(bundle) < composed.index(FIXED_OUTPUT_SEGMENT)


def test_legacy_bundle_carrying_markers_is_untouched():
    legacy_bundle = (
        "<!-- BEGIN FIXED: MCP INPUT SEGMENT -->\nold input\n"
        "<!-- END FIXED: MCP INPUT SEGMENT -->\n\nAgent Logic\n\n"
        "<!-- BEGIN FIXED: MCP OUTPUT SEGMENT -->\nold output\n"
        "<!-- END FIXED: MCP OUTPUT SEGMENT -->\n"
    )
    assert bundle_carries_fixed_segments(legacy_bundle)
    assert compose_bundle_context(legacy_bundle, interactive=True) == legacy_bundle


def test_editing_engine_asset_changes_what_reaches_the_agent():
    """Simulates AC-001's "no pack file touched" behaviour: monkeypatching the
    module-level segment constants (as editing the engine asset would, on the
    next import) changes composed output without any pack bundle changing.
    """
    import artalized_pipeline.agent_mcp_segments as segments_module

    original_input = segments_module.FIXED_INPUT_SEGMENT
    try:
        segments_module.FIXED_INPUT_SEGMENT = "<!-- BEGIN FIXED: MCP INPUT SEGMENT -->\nCHANGED\n<!-- END FIXED: MCP INPUT SEGMENT -->"
        composed = segments_module.compose_bundle_context("## Agent Logic\n", interactive=True)
        assert "CHANGED" in composed
    finally:
        segments_module.FIXED_INPUT_SEGMENT = original_input


# REQ-EXTENSION-099 AC-005 (DEV-002): the input segment carries one step-2
# variant per input-delivery mode and composition keeps only the matching one.


def test_input_segment_carries_both_delivery_variants():
    assert "<!-- BEGIN INPUT DELIVERY: read_input -->" in FIXED_INPUT_SEGMENT
    assert "<!-- BEGIN INPUT DELIVERY: interpolated -->" in FIXED_INPUT_SEGMENT


def test_interpolating_composition_drops_the_read_input_variant():
    composed = compose_bundle_context("## Agent Logic\n", interpolate_inputs=True, interactive=True)

    assert "read_input(name=" not in composed
    assert "already in your prompt, no `read_input` call" in composed
    assert "empty value" in composed
    assert "INPUT DELIVERY" not in composed


def test_read_input_composition_drops_the_interpolated_variant():
    composed = compose_bundle_context("## Agent Logic\n", interactive=True)

    assert 'read_input(name="upstream_output")' in composed
    assert "already in your prompt" not in composed
    assert "INPUT DELIVERY" not in composed


def test_both_modes_keep_the_shared_reference_paragraph_and_later_steps():
    for interpolate_inputs in (True, False):
        composed = compose_bundle_context(
            "## Agent Logic\n", interpolate_inputs=interpolate_inputs, interactive=True
        )
        assert "A reference is a `${...}` token" in composed
        assert "### 3. Static configuration" in composed
        assert composed.count("### 2. Declared upstream inputs") == 1


def test_hand_authored_bundle_with_variants_is_selected_too():
    template_text = _TEMPLATE_PATH.read_text()
    hand_authored = template_text[template_text.index("<!-- BEGIN FIXED: MCP INPUT SEGMENT") :]

    composed = compose_bundle_context(hand_authored, interpolate_inputs=True, interactive=True)

    assert "read_input(name=" not in composed
    assert "already in your prompt, no `read_input` call" in composed


def test_select_input_delivery_leaves_text_without_variant_markers_unchanged():
    legacy = '<!-- BEGIN FIXED: MCP INPUT SEGMENT -->\nread_input(name="x")\n<!-- END FIXED: MCP INPUT SEGMENT -->\n'

    assert select_input_delivery(legacy, interpolate_inputs=True) == legacy


# A node without the `human_input` tool (any node that is not `interactive: true`)
# is never composed around the dialogue loop.


def test_interactive_composition_keeps_the_dialogue_loop_and_the_conversation_step():
    composed = compose_bundle_context("## Agent Logic\n", interactive=True)

    assert FIXED_OUTPUT_SEGMENT in composed
    assert FIXED_NON_INTERACTIVE_OUTPUT_SEGMENT not in composed
    assert "### 4. The HITL conversation" in composed
    assert "NODE MODE" not in composed


def test_non_interactive_composition_shows_no_dialogue_call_or_step():
    composed = compose_bundle_context("## Agent Logic\n", interactive=False)

    assert "human_input(" not in composed
    assert "write_draft(" not in composed
    assert "HITL conversation" not in composed
    assert "NODE MODE" not in composed


def test_non_interactive_composition_ends_with_the_commit_segment_in_order():
    bundle = "## Agent Logic\n\nDo the thing.\n"
    composed = compose_bundle_context(bundle, interactive=False)

    assert FIXED_OUTPUT_SEGMENT not in composed
    assert composed.index(bundle) < composed.index(FIXED_NON_INTERACTIVE_OUTPUT_SEGMENT)
    assert 'write_output(name="<declared-key>"' in composed
    assert composed.count("## MCP Output Segment") == 1


def test_non_interactive_segment_names_no_open_hitl_turn():
    assert "no `human_input` tool" in FIXED_NON_INTERACTIVE_OUTPUT_SEGMENT
    assert "open no HITL turn" in FIXED_NON_INTERACTIVE_OUTPUT_SEGMENT


def test_non_interactive_composition_keeps_the_input_delivery_selection():
    composed = compose_bundle_context(
        "## Agent Logic\n", interpolate_inputs=True, interactive=False
    )

    assert "already in your prompt, no `read_input` call" in composed
    assert "read_input(name=" not in composed
    assert "### 3. Static configuration" in composed


def test_legacy_bundle_keeps_its_own_output_segment_for_a_non_interactive_node():
    legacy_bundle = (
        "<!-- BEGIN FIXED: MCP INPUT SEGMENT -->\nold input\n"
        "<!-- END FIXED: MCP INPUT SEGMENT -->\n\nAgent Logic\n\n"
        "<!-- BEGIN FIXED: MCP OUTPUT SEGMENT -->\nold output\n"
        "<!-- END FIXED: MCP OUTPUT SEGMENT -->\n"
    )

    assert compose_bundle_context(legacy_bundle, interactive=False) == legacy_bundle


def test_select_node_mode_leaves_text_without_mode_markers_unchanged():
    text = "no markers here\n"

    assert select_node_mode(text, interactive=True) == text
    assert select_node_mode(text, interactive=False) == text


def test_strip_fixed_segments_removes_the_non_interactive_segment_too():
    composed = compose_bundle_context("## Agent Logic\n", interactive=False)

    stripped = strip_fixed_segments(composed)

    assert "## MCP Output Segment" not in stripped
    assert "BEGIN FIXED" not in stripped
    assert "## Agent Logic" in stripped
