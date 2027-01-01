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

"""The FIXED MCP segments every agent bundle is composed around at
dispatch (see :func:`artalized_pipeline.runner._load_node_bundle_context`).

The segments used to be duplicated verbatim into every node bundle's
``context.md`` by ``tools/node_bundle_projection.py``. They now live once, in
``templates/agent_mcp_segments.md``, and are spliced around a bundle's
author-supplied region at dispatch time instead -- a change to the agent-side
MCP contract reaches every agent node without regenerating a single pack
file.

The input segment's step 2 is written twice, once per input-delivery mode,
each copy between an ``INPUT DELIVERY`` marker pair. Composition keeps only
the copy matching the node (:func:`select_input_delivery`): an agent node
with ``interpolate_inputs: true`` is told its inputs are already in its
prompt and is never shown a ``read_input`` call to make (REQ-EXTENSION-099).

Only an ``interactive: true`` node is given the ``human_input`` tool, so the
dialogue text reaches only such a node. The input segment's step 4 sits between
``NODE MODE: interactive`` markers (:func:`select_node_mode`), and a
non-interactive node gets the non-interactive output segment instead of the
dialogue loop: it opens no HITL turn and publishes no draft, because nobody
can answer or review either. Without the split a headless node was told to
call a tool that is not registered for it.
"""

import re
from pathlib import Path

_ASSET_PATH = Path(__file__).parent / "templates" / "agent_mcp_segments.md"

_INPUT_BEGIN = "<!-- BEGIN FIXED: MCP INPUT SEGMENT"
_INPUT_END = "<!-- END FIXED: MCP INPUT SEGMENT -->"
_OUTPUT_BEGIN = "<!-- BEGIN FIXED: MCP OUTPUT SEGMENT"
_OUTPUT_END = "<!-- END FIXED: MCP OUTPUT SEGMENT -->"
_NON_INTERACTIVE_OUTPUT_BEGIN = "<!-- BEGIN FIXED: MCP NON-INTERACTIVE OUTPUT SEGMENT"
_NON_INTERACTIVE_OUTPUT_END = "<!-- END FIXED: MCP NON-INTERACTIVE OUTPUT SEGMENT -->"

_INTERACTIVE_MODE_PATTERN = re.compile(
    r"<!-- BEGIN NODE MODE: interactive -->\n(?P<body>.*?)<!-- END NODE MODE: interactive -->\n\n?",
    re.DOTALL,
)

READ_INPUT_DELIVERY = "read_input"
INTERPOLATED_DELIVERY = "interpolated"
_DELIVERY_MODES = (READ_INPUT_DELIVERY, INTERPOLATED_DELIVERY)


def _delivery_variant_pattern(mode: str) -> "re.Pattern[str]":
    """Match one INPUT DELIVERY variant, its marker lines and the blank line after it."""
    return re.compile(
        rf"<!-- BEGIN INPUT DELIVERY: {mode} -->\n(?P<body>.*?)"
        rf"<!-- END INPUT DELIVERY: {mode} -->\n\n?",
        re.DOTALL,
    )


class AgentMcpSegmentAssetError(RuntimeError):
    """Raised when the packaged MCP-segment asset is missing or malformed.

    Named rather than allowed to surface as ``str.index``'s bare
    ``ValueError: substring not found``. This module reads its asset at
    import time, so a truncated or mis-packaged file made the whole
    ``artalized_pipeline`` package unimportable with a message naming
    neither the file nor the marker.
    """


def _slice_with_markers(text: str, begin_marker: str, end_marker: str) -> str:
    """Return the substring from ``begin_marker`` through ``end_marker`` inclusive."""
    begin = text.find(begin_marker)
    if begin == -1:
        raise AgentMcpSegmentAssetError(f"{_ASSET_PATH} carries no {begin_marker!r} marker")
    end = text.find(end_marker, begin)
    if end == -1:
        raise AgentMcpSegmentAssetError(
            f"{_ASSET_PATH} carries {begin_marker!r} but no closing {end_marker!r} after it"
        )
    return text[begin : end + len(end_marker)]


def _load_segments() -> tuple[str, str, str]:
    try:
        text = _ASSET_PATH.read_text(encoding="utf-8")
    except OSError as exc:
        raise AgentMcpSegmentAssetError(
            f"cannot read the packaged MCP-segment asset at {_ASSET_PATH}: {exc}"
        ) from exc
    fixed_input = _slice_with_markers(text, _INPUT_BEGIN, _INPUT_END)
    fixed_output = _slice_with_markers(text, _OUTPUT_BEGIN, _OUTPUT_END)
    fixed_non_interactive_output = _slice_with_markers(
        text, _NON_INTERACTIVE_OUTPUT_BEGIN, _NON_INTERACTIVE_OUTPUT_END
    )
    return fixed_input, fixed_output, fixed_non_interactive_output


# Read once at import time: the asset is packaged, static content, never
# mutated at runtime.
FIXED_INPUT_SEGMENT, FIXED_OUTPUT_SEGMENT, FIXED_NON_INTERACTIVE_OUTPUT_SEGMENT = _load_segments()


def bundle_carries_fixed_segments(bundle_text: str) -> bool:
    """Return whether ``bundle_text`` already carries the FIXED markers.

    A bundle that still carries them -- a hand-written bundle,
    or any other pack that has not migrated -- is a legacy bundle: the
    dispatch-time composition in :func:`compose_bundle_context` must leave it
    untouched rather than double-splicing the fixed segments around it.
    """
    return _INPUT_BEGIN in bundle_text or _OUTPUT_BEGIN in bundle_text


def strip_fixed_segments(bundle_text: str) -> str:
    """Return ``bundle_text`` without the FIXED MCP input and output segments.

    A single-shot node has no MCP server, so a legacy bundle that carries the
    segments itself must not hand them to a model that cannot act on them.
    Text without the markers is returned unchanged.
    """
    stripped = bundle_text
    for begin_marker, end_marker in (
        (_INPUT_BEGIN, _INPUT_END),
        (_OUTPUT_BEGIN, _OUTPUT_END),
        (_NON_INTERACTIVE_OUTPUT_BEGIN, _NON_INTERACTIVE_OUTPUT_END),
    ):
        begin = stripped.find(begin_marker)
        end = stripped.find(end_marker, begin) if begin != -1 else -1
        if begin != -1 and end != -1:
            stripped = stripped[:begin] + stripped[end + len(end_marker) :]
    return stripped


def select_input_delivery(text: str, interpolate_inputs: bool) -> str:
    """Return ``text`` with only the INPUT DELIVERY variant matching the node.

    The kept variant loses its two marker lines; the other variant is removed
    with its markers. Text without INPUT DELIVERY markers -- a legacy bundle
    that predates them -- is returned unchanged.
    """
    kept = INTERPOLATED_DELIVERY if interpolate_inputs else READ_INPUT_DELIVERY
    selected = text
    for mode in _DELIVERY_MODES:
        pattern = _delivery_variant_pattern(mode)
        if mode == kept:
            selected = pattern.sub(lambda match: match.group("body").lstrip("\n"), selected)
        else:
            selected = pattern.sub("", selected)
    return selected


def select_node_mode(text: str, interactive: bool) -> str:
    """Return ``text`` with the interactive-only blocks kept or dropped.

    An interactive node keeps each ``NODE MODE: interactive`` block without its
    two marker lines; a non-interactive node loses the block with its markers.
    Text without the markers is returned unchanged.
    """
    if interactive:
        return _INTERACTIVE_MODE_PATTERN.sub(lambda match: match.group("body"), text)
    return _INTERACTIVE_MODE_PATTERN.sub("", text)


def compose_bundle_context(
    bundle_text: str, interpolate_inputs: bool = False, *, interactive: bool
) -> str:
    """Return ``bundle_text`` composed with the fixed MCP segments around it.

    A segment-free bundle (the author-supplied ``AGENT LOGIC`` region alone)
    gains both fixed segments in the canonical order: input segment, the
    bundle's own text, output segment. The output segment is the dialogue loop
    for an ``interactive`` node and the non-interactive output segment for any
    other, because only an interactive node has the ``human_input`` tool. A
    bundle that already carries the FIXED markers is not re-composed (see
    :func:`bundle_carries_fixed_segments`), so it keeps whatever output segment
    it carries. Either way only the input-delivery variant matching
    ``interpolate_inputs`` (:func:`select_input_delivery`) and the node-mode
    blocks matching ``interactive`` (:func:`select_node_mode`) reach the agent;
    a legacy bundle without those markers is returned unchanged.

    ``interactive`` has no default: a caller that does not know the node's mode
    must not guess one, because the wrong guess hands a headless node a dialogue
    it cannot hold.
    """
    if bundle_carries_fixed_segments(bundle_text):
        composed = bundle_text
    else:
        output_segment = (
            FIXED_OUTPUT_SEGMENT if interactive else FIXED_NON_INTERACTIVE_OUTPUT_SEGMENT
        )
        composed = f"{FIXED_INPUT_SEGMENT}\n\n{bundle_text}\n\n{output_segment}"
    return select_node_mode(select_input_delivery(composed, interpolate_inputs), interactive)
