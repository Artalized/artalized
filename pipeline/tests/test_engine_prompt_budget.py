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

"""REQ-PIPELINE-118: the engine's own per-node prompt content has a measured budget.

The engine adds content around every agent node's own brief: prompt parts it
composes around the brief, a system prompt for declared instruction files, and
the artalized MCP server's tool schemas and deferred-tool listing. This module
defines one reference node, builds what the engine adds for it through the real
run path, counts each block with the engine's own ``estimate_tokens`` (chars / 4,
no tokenizer ships with the engine), and fails when the total outgrows the
committed budget. It also keeps ``doc/nodes/agent.md`` honest: every block the
engine can add is a row of the doc's table, and the estimate column equals what
this module computes.

Blocks that the reference node does not carry (pipeline context, bundle context,
interactive directive, instruction files, declared inputs, an interactive node's
tool) are each given one named fixture below, so the doc states a size for every
block without claiming a reference measurement that was not taken.
"""

import json
import re
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from artalized_pipeline import runner as _runner
from artalized_pipeline.agent_context import render_instruction_files
from artalized_pipeline.agent_mcp_segments import compose_bundle_context
from artalized_pipeline.assistant_backends import claude_code
from artalized_pipeline.assistant_backends.claude_code import (
    CLAUDE_ISOLATION_FLAGS,
    _build_llm_command,
)
from artalized_pipeline.models import (
    ContextMode,
    NodeType,
    OutputField,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.offered_context import estimate_tokens
from artalized_pipeline.runner import ALWAYS_LOAD_TOOLS_ENV_VAR, execute_agent_node
from artalized_server.mcp import McpServer

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
AGENT_DOC = REPOSITORY_ROOT / "doc" / "nodes" / "agent.md"
DOC_SECTION_HEADING = "### Engine-added content per node"

#: The committed per-node budget, in estimated tokens, for the engine-added content of the
#: reference node: its I/O manifest, its always-loaded tool schemas and its deferred-tool
#: listing. The post-change estimate plus 5 percent, rounded up to the next 50 tokens
#: (doc/nodes/agent.md states the same figure and its derivation).
ENGINE_ADDED_BUDGET_TOKENS = 550

# --- The reference node -------------------------------------------------------------------

#: The reference node's own brief: a fixed 1.1 KB literal, so the reference does not change
#: when a pipeline's shape does. Not engine-added.
REFERENCE_BRIEF = (
    "Review the attached change description and decide whether it is ready to merge. "
    "Read the description once, list every risk you can name, and weigh each risk against "
    "the benefit the change claims. A risk counts only when you can point at the sentence "
    "that raises it. Prefer a short answer that names the two or three risks that matter "
    "over a long answer that names them all. When the change is ready, say so in one "
    "sentence and stop. When it is not ready, say what must change first and why that "
    "change comes before any other. Do not propose follow-up work that the change "
    "description does not mention, do not restate the description back to the reader, and "
    "do not hedge: a reviewer who cannot decide has not finished reading. Write the "
    "decision as a single word, ready or not-ready, and write the reasoning as plain "
    "sentences a colleague could read in under a minute without opening the change itself. "
    "Keep every sentence concrete: name the file, the function or the requirement that the "
    "sentence is about, and drop any sentence that would read the same for a different change."
)
REFERENCE_OUTPUT_KEY = "decision"

# --- One named fixture per block the reference node does not carry ------------------------

PIPELINE_CONTEXT_FIXTURE = "All nodes in this pipeline review changes for the payments service."
BUNDLE_TEXT_FIXTURE = "# Review Agent Context\n\nDecide whether the change is ready to merge.\n"
INSTRUCTION_FILE_FIXTURE_NAME = "docs/review-rules.md"
INSTRUCTION_FILE_FIXTURE_TEXT = "Every finding names a file and a line.\n"
INPUT_KEY_FIXTURE = "change_description"


@dataclass(frozen=True)
class Block:
    """One block of engine-added content: its doc row id, the text and where it comes from."""

    block_id: str
    text: str

    @property
    def tokens(self) -> int:
        return estimate_tokens(self.text)


def _reference_node() -> PipelineNode:
    return PipelineNode(
        id="review",
        type=NodeType.AGENT,
        prompt=REFERENCE_BRIEF,
        output_schema={REFERENCE_OUTPUT_KEY: OutputField(type="string")},
        context=ContextMode.FRESH,
    )


def _reference_config() -> PipelineConfig:
    return PipelineConfig(id="reference", ai_tool="claude", nodes=[])


@contextmanager
def _captured_spawn():
    """Run an agent node with a mocked spawn; yield a holder of the built argv and MCP config."""
    proc = MagicMock()
    proc.pid = None
    proc.returncode = 0
    proc.stdout = MagicMock()
    proc.stdout.readline = AsyncMock(return_value=b"")
    proc.stderr = MagicMock()
    proc.stderr.readline = AsyncMock(return_value=b"")
    proc.wait = AsyncMock(return_value=0)
    captured: dict = {}
    real_write = _runner.write_mcp_config_file

    def _record(config, *places):
        captured["mcp_config"] = json.loads(json.dumps(config))
        return real_write(config, *places)

    with (
        patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ) as spawn,
        patch("artalized_pipeline.runner.write_mcp_config_file", side_effect=_record),
    ):
        captured["spawn"] = spawn
        yield captured


def _run_node(node: PipelineNode, tmp_path: Path) -> dict:
    with _captured_spawn() as captured:
        execute_agent_node(node, _reference_config(), tmp_path, {}, "pipe-1", node_run_id="nr-1")
    captured["argv"] = captured["spawn"].call_args[0][0]
    captured["prompt"] = captured["argv"][captured["argv"].index("-p") + 1]
    return captured


def _tool_listing(tmp_path: Path, always_loaded: set[str], interactive: bool = False) -> list[dict]:
    """Return the tools the artalized MCP server lists for a node loading ``always_loaded``."""
    server = McpServer(
        run_id="run-1",
        node_id="node-1",
        workspace_root=tmp_path,
        db_path=tmp_path / "state.db",
        interactive=interactive,
        always_load_tools=frozenset(always_loaded),
    )
    return server._handle_tools_list(req_id=1)["result"]["tools"]


def _schema_text(tools: list[dict]) -> str:
    """The text a tool schema costs: name, description and input schema as compact JSON."""
    return "\n".join(
        json.dumps(
            {key: tool[key] for key in ("name", "description", "inputSchema")},
            separators=(",", ":"),
        )
        for tool in tools
    )


def _deferred_listing_text(tools: list[dict]) -> str:
    """The deferred-tool listing: one fully-qualified tool name per line."""
    return "\n".join(f"mcp__artalized__{tool['name']}" for tool in tools)


def _split_by_load_hint(tools: list[dict]) -> tuple[list[dict], list[dict]]:
    loaded = [tool for tool in tools if "_meta" not in tool]
    deferred = [tool for tool in tools if "_meta" in tool]
    return loaded, deferred


def reference_blocks(tmp_path: Path) -> list[Block]:
    """Build the reference node's engine-added blocks through the real run path."""
    captured = _run_node(_reference_node(), tmp_path)
    prompt = captured["prompt"]
    assert prompt.endswith(REFERENCE_BRIEF), "the node's own brief must be the last prompt part"
    manifest = prompt[: -len(REFERENCE_BRIEF)].rstrip("\n")

    env = captured["mcp_config"]["mcpServers"]["artalized"]["env"]
    loaded_names = set(env[ALWAYS_LOAD_TOOLS_ENV_VAR].split(","))
    loaded, deferred = _split_by_load_hint(_tool_listing(tmp_path, loaded_names))
    return [
        Block("io_manifest", manifest),
        Block("always_loaded_tool_schemas", _schema_text(loaded)),
        Block("deferred_tool_listing", _deferred_listing_text(deferred)),
    ]


def reference_total_tokens(tmp_path: Path) -> int:
    return sum(block.tokens for block in reference_blocks(tmp_path))


def fixture_blocks(tmp_path: Path) -> list[Block]:
    """Blocks the reference node does not carry, each estimated from its named fixture.

    A block of author-supplied text is counted as what the engine adds around it, so the
    pipeline-context and additional-context rows show only the join separator.
    """
    interactive_tools = _tool_listing(tmp_path, {"human_input"}, interactive=True)
    input_node = PipelineNode(
        id="review",
        type=NodeType.AGENT,
        prompt=REFERENCE_BRIEF,
        output_schema={REFERENCE_OUTPUT_KEY: OutputField(type="string")},
        input_map={INPUT_KEY_FIXTURE: "${nodes.begin.output}"},
    )
    with_input = _runner._build_io_manifest(input_node, tmp_path)
    without_input = _runner._build_io_manifest(_reference_node(), tmp_path)
    composed_bundle = compose_bundle_context(BUNDLE_TEXT_FIXTURE, interactive=False)
    instruction_file = tmp_path / INSTRUCTION_FILE_FIXTURE_NAME
    instruction_file.parent.mkdir(parents=True, exist_ok=True)
    instruction_file.write_text(INSTRUCTION_FILE_FIXTURE_TEXT, encoding="utf-8")
    rendered = render_instruction_files((instruction_file,), tmp_path)
    return [
        Block("pipeline_context", "\n\n"),
        Block("bundle_context", composed_bundle[len(BUNDLE_TEXT_FIXTURE) :]),
        Block("input_manifest_addition", with_input[len(without_input) :]),
        Block("interactive_directive", claude_code._INTERACTIVE_AGENT_DIRECTIVE),
        Block("instruction_files_system_prompt", rendered[len(INSTRUCTION_FILE_FIXTURE_TEXT) :]),
        Block(
            "interactive_tool_schema",
            _schema_text([tool for tool in interactive_tools if tool["name"] == "human_input"]),
        ),
    ]


# --- The budget ---------------------------------------------------------------------------


def test_reference_brief_is_a_fixed_one_kilobyte_literal():
    assert 1000 <= len(REFERENCE_BRIEF.encode("utf-8")) <= 1200


def test_reference_node_runs_isolated_with_the_default_tool_set(tmp_path):
    captured = _run_node(_reference_node(), tmp_path)

    argv = captured["argv"]
    for flag in CLAUDE_ISOLATION_FLAGS:
        assert flag in argv
    assert "--tools" not in argv
    assert "--append-system-prompt-file" not in argv


def test_engine_added_content_of_the_reference_node_is_within_budget(tmp_path):
    blocks = reference_blocks(tmp_path)

    total = sum(block.tokens for block in blocks)
    breakdown = ", ".join(f"{block.block_id}={block.tokens}" for block in blocks)
    assert total <= ENGINE_ADDED_BUDGET_TOKENS, (
        f"the reference node's engine-added content is about {total} tokens "
        f"({breakdown}), over the committed budget of {ENGINE_ADDED_BUDGET_TOKENS}. Shrink "
        "the block that grew, or raise ENGINE_ADDED_BUDGET_TOKENS here and in "
        "doc/nodes/agent.md together with the measurement that justifies it."
    )


def test_budget_fails_when_the_engine_adds_a_block(tmp_path):
    baseline = reference_total_tokens(tmp_path)

    with patch.object(
        _runner,
        "_build_io_manifest",
        side_effect=lambda *args, **kwargs: "x" * 4000,
    ):
        grown = reference_total_tokens(tmp_path)

    assert grown > baseline
    assert grown > ENGINE_ADDED_BUDGET_TOKENS


def test_reference_prompt_carries_no_separate_output_directive(tmp_path):
    # REQ-PIPELINE-118 AC-004: the I/O manifest's Outputs section is the one place the
    # obligation to write each declared key is stated.
    prompt = _run_node(_reference_node(), tmp_path)["prompt"]

    assert prompt.count(f"`{REFERENCE_OUTPUT_KEY}`") == 1
    assert "declared output key(s)" not in prompt
    assert "output-writing tool" not in prompt


def test_reference_loads_only_write_output_up_front(tmp_path):
    captured = _run_node(_reference_node(), tmp_path)

    env = captured["mcp_config"]["mcpServers"]["artalized"]["env"]
    assert env[ALWAYS_LOAD_TOOLS_ENV_VAR] == "write_output"


def test_every_prompt_part_the_engine_composes_is_accounted_for(tmp_path):
    # Fails when `_build_llm_command` starts adding a prompt part this module (and the doc's
    # table) does not know: author parts are sentinels, the one engine part is the directive.
    sentinels = ["PIPELINE-CONTEXT", "BUNDLE", "MANIFEST", "INLINE", "ADDITIONAL"]  # prompt order
    mcp_path = tmp_path / "mcp.json"
    mcp_path.write_text("{}")

    command = _build_llm_command(
        ai_tool="claude",
        skill=None,
        model_id=None,
        context=ContextMode.FRESH,
        additional_context="ADDITIONAL",
        predecessor_session_id=None,
        mcp_config_path=mcp_path,
        pipeline_context="PIPELINE-CONTEXT",
        interactive=True,
        inline_prompt="INLINE",
        node_bundle_context="BUNDLE",
        io_manifest="MANIFEST",
    )

    parts = command[command.index("-p") + 1].split("\n\n")
    assert parts == [*sentinels, claude_code._INTERACTIVE_AGENT_DIRECTIVE]


# --- The documentation --------------------------------------------------------------------

DOC_BLOCK_IDS = (
    "pipeline_context",
    "bundle_context",
    "io_manifest",
    "input_manifest_addition",
    "interactive_directive",
    "instruction_files_system_prompt",
    "always_loaded_tool_schemas",
    "interactive_tool_schema",
    "deferred_tool_listing",
    "cli_mcp_framing",
)

#: Rows the doc states from a live measurement only; no offline estimate exists.
LIVE_ONLY_BLOCK_IDS = frozenset({"cli_mcp_framing"})


def _doc_rows() -> dict[str, list[str]]:
    """Return the doc's per-block table rows keyed by block id, cells as stripped strings."""
    text = AGENT_DOC.read_text(encoding="utf-8")
    assert DOC_SECTION_HEADING in text, f"doc/nodes/agent.md has no '{DOC_SECTION_HEADING}'"
    section = text.split(DOC_SECTION_HEADING, 1)[1].split("\n### ", 1)[0]
    rows: dict[str, list[str]] = {}
    for line in section.splitlines():
        match = re.match(r"\|\s*`(?P<id>[a-z_]+)`\s*\|(?P<rest>.*)\|\s*$", line)
        if match:
            rows[match["id"]] = [cell.strip() for cell in match["rest"].split("|")]
    return rows


def _estimate_cell(cells: list[str]) -> int:
    """The estimate column is the last column; a number, with thousands separators allowed."""
    return int(re.sub(r"[^\d]", "", cells[-1]))


def test_doc_table_lists_every_engine_added_block():
    rows = _doc_rows()

    assert set(rows) == set(DOC_BLOCK_IDS)


def test_doc_estimates_equal_what_this_module_computes(tmp_path):
    rows = _doc_rows()
    computed = {block.block_id: block.tokens for block in reference_blocks(tmp_path)}
    computed |= {block.block_id: block.tokens for block in fixture_blocks(tmp_path)}

    mismatches = {
        block_id: (computed[block_id], cells[-1])
        for block_id, cells in rows.items()
        if block_id not in LIVE_ONLY_BLOCK_IDS and computed[block_id] != _estimate_cell(cells)
    }
    assert not mismatches, f"doc/nodes/agent.md estimate column is stale: {mismatches}"


def test_doc_states_the_committed_budget():
    text = AGENT_DOC.read_text(encoding="utf-8")
    section = text.split(DOC_SECTION_HEADING, 1)[1].split("\n### ", 1)[0]

    stated = re.search(r"\*\*(?P<tokens>[\d,]+)\s+tokens\*\*", section)
    assert stated, "the doc section must state the budget as **N tokens**"
    assert int(stated["tokens"].replace(",", "")) == ENGINE_ADDED_BUDGET_TOKENS


def test_budget_is_the_post_change_estimate_plus_five_percent_rounded_to_fifty(tmp_path):
    total = reference_total_tokens(tmp_path)

    headroom = total * 1.05
    expected = int(-(-headroom // 50) * 50)
    assert ENGINE_ADDED_BUDGET_TOKENS == expected, (
        f"estimate {total} + 5% rounded up to the next 50 is {expected}"
    )


@pytest.mark.parametrize("block_id", sorted(set(DOC_BLOCK_IDS) - LIVE_ONLY_BLOCK_IDS))
def test_every_estimated_block_has_a_computed_figure(tmp_path, block_id):
    computed = {block.block_id for block in reference_blocks(tmp_path)}
    computed |= {block.block_id for block in fixture_blocks(tmp_path)}

    assert block_id in computed
