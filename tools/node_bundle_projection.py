#!/usr/bin/env python3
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

"""Project an agent node's ``context.md`` bundle from an authored source.

An agent node's inputs and outputs travel over MCP, not over argv, and the
agent never sees its own contract: no call returns it and nothing inlines it.
The key lists reach the agent only through this file. Without it an agent
node's entire prompt is a bare slash command -- no input keys, no output
keys, nothing.

A bundle used to carry the two FIXED MCP segments (input and output) copied
verbatim around its own AUTHOR-SUPPLIED region, one full copy per node
bundle. Those segments are now supplied at dispatch time instead --
``artalized_pipeline.runner._load_node_bundle_context`` composes them around
whatever this module renders (REQ-EXTENSION-027 AC-001) -- so a projected
bundle carries only the AUTHOR-SUPPLIED region: the workflow's own brief and
its declared key map, nothing a template already fixes.

:func:`render_agent_logic` renders the AUTHOR-SUPPLIED region itself, from a
small, source-neutral :class:`BundleSource` value object, and
:func:`project_from_workflow` is the adapter that fills it from an authored
workflow document and newline-terminates the result -- which is the whole of
a projected bundle's content.

The AUTHOR-SUPPLIED marker this module emits, ``_AUTHOR_LOGIC_BEGIN``, is
spelled without the trailing "-- the only section you write" suffix that
``packs/_templates/hitl-agent.workflow.md`` and hand-written bundles carry.
That suffix is authoring guidance for a human editing the template; a
generated bundle is never hand-edited, so the generator has always emitted
the unsuffixed form, and this module preserves that spelling exactly so a
regenerated bundle stays byte-identical to what is already committed.
"""

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

#: See the module docstring for why this is unsuffixed where the template's
#: own authoring comment is not.
_AUTHOR_LOGIC_BEGIN = "<!-- BEGIN AUTHOR-SUPPLIED: AGENT LOGIC -->"
_AUTHOR_LOGIC_END = "<!-- END AUTHOR-SUPPLIED: AGENT LOGIC -->"

#: One instruction, stated once in the agent-prompt template: narration is output
#: tokens on every turn (doc/pipeline-authoring.md#output-delivery).
NO_NARRATION_INSTRUCTION = (
    "Skip any progress narration. Once the work is finished, report its results and the declared outputs, and nothing else."
)



def repo_root() -> Path:
    """Return the artalized tree this tool ships in."""
    return Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class BundleSource:
    """Source-kind-neutral material for one agent node's AUTHOR-SUPPLIED region.

    An adapter for a given source kind (a workflow
    document, ...) fills this and hands it to :func:`render_agent_logic`.
    Nothing in this shape names a source kind, so the renderer stays the one
    place the AUTHOR-SUPPLIED region is composed regardless of where the
    material came from.

    Attributes:
        source_ref: The source's own identity, already formatted for the
            do-not-edit header (for example "the `foo` workflow").
        regenerate_with: The command a reader runs to regenerate this file,
            already formatted for the same header.
        role: One-line statement of what this agent is for.
        input_keys: The node's declared inputs, each as
            ``(input_key, carries, optional)`` -- the key the agent reads,
            what value it carries, and whether it may be absent. Empty means
            the node declares no inputs.
        outputs: The node's declared outputs, each as ``(key, description)``.
            Empty means the node declares none.
        body: The AUTHOR-SUPPLIED prose itself, already assembled.
        inherited_keys: Inputs a forking node is not handed because its base
            session already holds them, each as ``(input_key, carries,
            base_node_id)``. Empty for every node that forks nothing.
        input_notes: Optional ``input_key -> sentence`` appended to that key's
            line, for an input whose meaning the workflow text cannot state
            (a topology-declared pipeline input).
    """

    source_ref: str
    regenerate_with: str
    role: str
    input_keys: list[tuple[str, str, bool]]
    outputs: list[tuple[str, str]]
    body: str | None = None
    inherited_keys: tuple[tuple[str, str, str], ...] = ()
    input_notes: dict[str, str] = field(default_factory=dict)


def render_agent_logic(source: BundleSource) -> str:
    """Return the AUTHOR-SUPPLIED region: header, role, key lists, and body.

    Only the key *mapping* is emitted for inputs, not the descriptions: the
    body below renders its own declared contract, and repeating it here would
    put two statements of one interface in the same file -- the exact drift
    the format forbids. What the body cannot say is the key
    each value arrives under, since that name is chosen by the projection
    rather than by the source.

    A node with no declared outputs still gets an explicit "declares none"
    line rather than silence, because the template's own guidance is that an
    unnamed key is a key the agent will not write -- silence here would read
    as an omission rather than as a contract with nothing in it.
    """
    consumed = "\n".join(
        f"- `{key}` carries `{carries}`{' (optional; may be absent)' if optional else ''}"
        f"{' -- ' + source.input_notes[key] if key in source.input_notes else ''}"
        for key, carries, optional in source.input_keys
    )
    produced = "\n".join(f"- `{key}` (optional) — {description}" for key, description in source.outputs)

    logic = [
        _AUTHOR_LOGIC_BEGIN,
        "",
        "## Agent Logic",
        "",
        f"> Generated from {source.source_ref}. Do not edit by hand:",
        f"> regenerate with {source.regenerate_with}. The body below is the",
        "> workflow's own text, and the key lists that follow state the contract it declares.",
        "",
        f"**Role** — {source.role}",
        "",
        NO_NARRATION_INSTRUCTION,
        "",
        "### Input keys",
        "",
        "Each key below names the value it holds; the step text further down explains what that value means.",
        "",
        consumed or "- This node declares no inputs.",
        "",
    ]
    if source.inherited_keys:
        logic += [
            "### Already in this session",
            "",
            "This node forks a base session that was handed each value below. Use it from the "
            "conversation; it is not an input key here, so do not read it again.",
            "",
            *(
                f"- `{key}` carries `{carries}` (from `{base}`)"
                for key, carries, base in source.inherited_keys
            ),
            "",
        ]
    if produced:
        logic += ["### Declared outputs", "", produced, ""]
    else:
        logic += [
            "### Declared outputs",
            "",
            "- None. This node ends by publishing a draft and closing the dialogue, without writing any output key.",
            "",
        ]
    logic += ["### What this step does", "", (source.body or "").strip(), "", _AUTHOR_LOGIC_END]

    return "\n".join(logic)


_FENCE_RE = re.compile(r"^(?:```|~~~)")

#: A top-level (``## ``) heading line -- the only granularity sections split on.
#: The negative lookahead keeps a ``### `` line from being mistaken for one.
_TOP_HEADING_RE = re.compile(r"^## (?!#)")

#: Any ATX heading line (one to six ``#`` characters followed by a space),
#: matched for the demote step. Demotion applies uniformly regardless of level.
_ANY_HEADING_RE = re.compile(r"^(#{1,6}) ")


def _split_frontmatter(text: str) -> tuple[dict, str]:
    """Split a ``---``-delimited YAML frontmatter block from the document body.

    Only the frontmatter's own opening and closing delimiters are consumed --
    a naive split on every ``---`` line would also catch the horizontal rules
    a workflow document uses between phases. Because the frontmatter sits at
    the very top of the file, its closing delimiter is unambiguously the
    first standalone ``---`` line encountered after the opening one, as long
    as the frontmatter's own YAML contains no such line (it does not: plain
    keys, a list, and one nested mapping).
    """
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].strip() != "---":
        raise ValueError("workflow document does not open with a '---' frontmatter delimiter")
    for index in range(1, len(lines)):
        if lines[index].strip() == "---":
            frontmatter = yaml.safe_load("".join(lines[1:index])) or {}
            return frontmatter, "".join(lines[index + 1 :])
    raise ValueError("workflow document's frontmatter is never closed with a '---' delimiter")


def _drop_title(body: str) -> str:
    """Drop the document's leading ``# `` title and any blank lines before it.

    The bundle builds its own heading structure under one ``## Agent Logic``
    root; the source document's title names the document, not the agent's
    role, and has no place in the projected body.
    """
    lines = body.splitlines(keepends=True)
    index = 0
    while index < len(lines) and lines[index].strip() == "":
        index += 1
    if index < len(lines) and lines[index].startswith("# ") and not lines[index].startswith("## "):
        index += 1
    return "".join(lines[index:])


def _split_top_sections(body: str) -> list[tuple[str | None, list[str]]]:
    """Split ``body`` into ``(heading, lines)`` chunks at each ``## `` heading.

    ``heading`` is ``None`` for any content preceding the first ``## `` line
    (expected to be empty once :func:`_drop_title` has run). A line inside a
    fenced code block is never treated as a heading boundary, so a ``##``
    appearing in an example command does not fracture the section it lives
    in.
    """
    sections: list[tuple[str | None, list[str]]] = []
    heading: str | None = None
    lines: list[str] = []
    in_fence = False
    for line in body.splitlines(keepends=True):
        if _FENCE_RE.match(line.lstrip()):
            in_fence = not in_fence
            lines.append(line)
            continue
        if not in_fence and _TOP_HEADING_RE.match(line):
            sections.append((heading, lines))
            heading = line[3:].strip()
            lines = [line]
            continue
        lines.append(line)
    sections.append((heading, lines))
    return sections


def _demote_headings(text: str) -> str:
    """Demote every ATX heading in ``text`` by one level (``##`` -> ``###``).

    The source's own heading structure nests one level deeper under the
    bundle's single ``## Agent Logic`` root; the text of each heading is
    untouched, only its leading ``#`` run gains one character. A line inside
    a fenced code block is skipped, so a Python ``#`` comment in an example
    is never mistaken for a heading.
    """
    out: list[str] = []
    in_fence = False
    for line in text.splitlines(keepends=True):
        if _FENCE_RE.match(line.lstrip()):
            in_fence = not in_fence
            out.append(line)
            continue
        if not in_fence and _ANY_HEADING_RE.match(line):
            out.append("#" + line)
            continue
        out.append(line)
    return "".join(out)


def _carry_sections(body: str, exclude: list[str]) -> str:
    """Return ``body`` with each excluded ``## `` section dropped and the rest demoted.

    ``exclude`` names top-level source headings verbatim. A name that does not
    match any section in the document is an error, not a no-op: silently
    accepting it would let a renamed section start being carried across
    (or a retired one keep being excluded for no reason) with nothing to
    notice. Everything not named is carried -- there is no allow-list and no
    heuristic for what counts as agent-facing prose.
    """
    sections = _split_top_sections(body)
    present = {heading for heading, _ in sections if heading is not None}
    unmatched = sorted(set(exclude) - present)
    if unmatched:
        raise ValueError(f"node-bundle.exclude names section(s) not present in the source: {unmatched}")

    kept: list[str] = []
    for heading, lines in sections:
        if heading is not None and heading in exclude:
            continue
        kept.extend(lines)
    return _demote_headings("".join(kept))


def project_from_workflow(
    workflow_text: str,
    regenerate_with: str,
    node_inputs: dict[str, str],
    outputs: dict[str, dict],
) -> str:
    """Return the agent node's ``context.md``, projected from a workflow document.

    ``workflow_text`` is the full authored source file, frontmatter included.
    ``node_inputs`` is the pipeline YAML node's own ``input:`` map (key to
    ``${...}`` reference expression); a workflow document declares no
    human-readable description or optionality for a key beyond that
    expression, so the expression itself is what the rendered key list shows
    as what the key "carries", and every key is treated as required.
    ``outputs`` is the node bundle's ``contract.json`` ``output`` map, or an
    empty dict for a source kind -- like this one -- that declares no
    machine-readable outputs; :func:`render_agent_logic` renders an empty
    ``outputs`` as an explicit "declares none" line rather than as silence.

    ``contract.json`` and ``node.yaml`` are not projected here: a workflow
    document declares no interface to project them from, so this function
    touches neither file.
    """
    frontmatter, body = _split_frontmatter(workflow_text)
    exclude = frontmatter.get("node-bundle", {}).get("exclude", [])
    logic_body = _carry_sections(_drop_title(body), exclude)

    source = BundleSource(
        source_ref="the `" + frontmatter["id"] + "` workflow",
        regenerate_with=regenerate_with,
        role=" ".join(frontmatter["description"].split()),
        input_keys=[(key, expression, False) for key, expression in node_inputs.items()],
        outputs=[(name, spec["description"]) for name, spec in outputs.items()],
        body=logic_body,
    )

    return f"{render_agent_logic(source)}\n"
