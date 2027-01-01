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

"""Drift guard for every committed agent-node bundle, and a reproduction of
finding 9b (REQ-EXTENSION-009).

An agent node's ``context.md`` is generated, not authored: a human never edits
it directly, an adapter projects it from an authored source. Nothing before
this module compared a committed bundle to what its source currently projects,
so a bundle could drift from its source the same way the
`artalized-pipeline-generator` bundle once drifted from a hand-copy of its
workflow document (finding 9b in ``doc/workflow-fragment-verdict.md``) -- silently,
until someone noticed the two disagreed.

Conditionality
--------------
Two agent-node bundles anchor this module's residue/no-side-effects guards
(``_BUNDLE_DIRS``), sourced from two different kinds of authored material:

- ``packs/artalized/nodes/artalized-pipeline-generator/context.md`` is
  projected from an authored workflow document that lives in *this*
  repository (``packs/artalized/sources/pipeline.generator.workflow.md``).
  Its source is local, so the drift check for this bundle runs
  **unconditionally** -- there is nothing for it to skip on, and it must pass
  on every checkout.
- The remaining bundles in ``_BUNDLE_DIRS`` (``subphase_auto_select``,
  ``execution_serial_branch``, ``phase_3_resolve_flagged_gaps``,
  ``dispatch_and_validate_per_scope_branch``) are each projected from a
  acme workflow fragment manifest. Every byte-for-byte drift check
  for these -- and for every other file each workflow's projection emits --
  now runs unconditionally too, against the committed manifest fixtures
  ``test_projection_manifest_fixtures.py`` owns (REQ-EXTENSION-024): that
  module is the single unconditional drift check for every projected
  workflow, so it is not duplicated here. This module keeps only the
  checks that module cannot express generically: the residue/no-side-effects
  guards below (representative bundles), and the few assertions further down
  this file that read a manifest for a reason other than a byte comparison
  (the ``narrative``-kind real-manifest proof) -- all fixture-driven, none needing a companion checkout.

Either way, the check never rewrites the committed bundle: on success it
compares byte for byte and reports the drift; on failure it changes nothing
on disk (see
``TestNoResidueAndNoSideEffects.test_running_this_module_writes_to_neither_committed_bundle``).
"""

import difflib
import json
import re
import sys
from pathlib import Path

import pytest
import yaml

# node_bundle_projection is a sibling script module under tools/, not an
# installed package -- make it importable the way the generator and the CLI
# entry point both do.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from node_bundle_projection import (
    NO_NARRATION_INSTRUCTION,
    BundleSource,
    project_from_workflow,
    render_agent_logic,
    repo_root,
)

from tests.test_hitl_agent_template import MCP_TOOL_NAMES

_REPO_ROOT = repo_root()

# --- The artalized-pipeline-generator bundle: sourced from a workflow document in this repository.
_WORKFLOW_SOURCE = _REPO_ROOT / "packs" / "artalized" / "sources" / "pipeline.generator.workflow.md"
_WORKFLOW_PIPELINE = (
    _REPO_ROOT / "packs" / "artalized" / "pipelines" / "artalized-pipeline-generator.yaml"
)
_WORKFLOW_NODE_ID = "generate"
_WORKFLOW_BUNDLE_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "artalized-pipeline-generator"

# --- The artalized-pipeline-optimizer bundle: sourced from a workflow document in this
# --- repository, the same local-source shape as the generator bundle above.
_OPTIMIZER_WORKFLOW_SOURCE = (
    _REPO_ROOT / "packs" / "artalized" / "sources" / "pipeline.optimizer.workflow.md"
)
_OPTIMIZER_WORKFLOW_PIPELINE = (
    _REPO_ROOT / "packs" / "artalized" / "pipelines" / "artalized-pipeline-optimizer.yaml"
)
_OPTIMIZER_WORKFLOW_NODE_ID = "optimize"
_OPTIMIZER_WORKFLOW_BUNDLE_DIR = (
    _REPO_ROOT / "packs" / "artalized" / "nodes" / "artalized-pipeline-optimizer"
)


#: Every committed agent-node bundle under this module's residue and
#: no-side-effects guards. A new bundle extends this tuple; the tests below
#: derive their cases from it rather than adding a near-identical test
#: function per bundle.
_BUNDLE_DIRS = (
    _WORKFLOW_BUNDLE_DIR,
    _OPTIMIZER_WORKFLOW_BUNDLE_DIR,
)

#: Snapshot taken at import time, before any test in this module has run --
#: the baseline the no-side-effects guard re-asserts against at the end.
_COMMITTED_BYTES_AT_IMPORT = {
    bundle_dir: (bundle_dir / "context.md").read_bytes() for bundle_dir in _BUNDLE_DIRS
}


def _segment(text: str, start: str, end: str) -> str:
    return text[text.index(start) : text.index(end) + len(end)]


def _drift_message(bundle_path: Path, committed: str, fresh: str, regenerate_with: str) -> str:
    """Return a failure message naming the first differing hunk and how to fix it.

    Mirrors ``test_dogfooded_workspace_freshness.py``'s failure style: a
    developer who edited ``context.md`` by hand should learn from this
    message what to run instead of what changed in the abstract.
    """
    diff = list(
        difflib.unified_diff(
            committed.splitlines(keepends=True),
            fresh.splitlines(keepends=True),
            fromfile=str(bundle_path),
            tofile="freshly projected",
        )
    )
    hunk: list[str] = []
    in_hunk = False
    for line in diff:
        if line.startswith("@@"):
            if in_hunk:
                break
            in_hunk = True
        if in_hunk:
            hunk.append(line)
    return (
        f"{bundle_path} has drifted from its source.\n"
        + "".join(hunk)
        + f"\nDo not hand-edit the bundle. Regenerate it with:\n  {regenerate_with}\n"
    )


def _project_local_workflow(
    workflow_text: str,
    workflow_source: Path,
    workflow_pipeline: Path,
    node_id: str,
    bundle_dir: Path,
) -> str:
    """Return a local-source workflow bundle's projection of ``workflow_text``.

    Shared by every local-source (non-manifest) drift check in this module
    -- the artalized-pipeline-generator and artalized-pipeline-optimizer
    bundles, and the finding-9b mutation tests below -- all projecting a
    workflow document through the same adapter, differing only in which
    workflow/pipeline/node/bundle quadruple is under test and whether
    ``workflow_text`` is the real file or a mutated copy of it.
    """
    pipeline = yaml.safe_load(workflow_pipeline.read_text())
    node_inputs = pipeline["pipeline"]["nodes"][node_id]["input"]
    contract_path = bundle_dir / "contract.json"
    outputs = (
        json.loads(contract_path.read_text()).get("output", {}) if contract_path.is_file() else {}
    )
    regenerate_with = (
        f"tools/project_node_bundle.py --workflow {workflow_source.relative_to(_REPO_ROOT)} "
        f"--pipeline {workflow_pipeline.relative_to(_REPO_ROOT)} --node {node_id} "
        f"--out {(bundle_dir / 'context.md').relative_to(_REPO_ROOT)}"
    )
    return project_from_workflow(workflow_text, regenerate_with, node_inputs, outputs)


def _project_workflow(workflow_text: str) -> str:
    """Return the artalized-pipeline-generator projection of ``workflow_text``.

    Thin wrapper kept for the finding-9b mutation tests below, which are
    specific to the generator bundle.
    """
    return _project_local_workflow(
        workflow_text, _WORKFLOW_SOURCE, _WORKFLOW_PIPELINE, _WORKFLOW_NODE_ID, _WORKFLOW_BUNDLE_DIR
    )


class TestTheInRepoBundleMatchesItsSource:
    """Group 1: local-source bundles, checked unconditionally."""

    def test_the_artalized_pipeline_generator_bundle_matches_its_workflow_source(self) -> None:
        fresh = _project_workflow(_WORKFLOW_SOURCE.read_text())
        committed = (_WORKFLOW_BUNDLE_DIR / "context.md").read_text()

        assert fresh == committed, _drift_message(
            _WORKFLOW_BUNDLE_DIR / "context.md",
            committed,
            fresh,
            "tools/project_node_bundle.py --workflow "
            f"{_WORKFLOW_SOURCE.relative_to(_REPO_ROOT)} --pipeline "
            f"{_WORKFLOW_PIPELINE.relative_to(_REPO_ROOT)} --node {_WORKFLOW_NODE_ID} --out "
            f"{(_WORKFLOW_BUNDLE_DIR / 'context.md').relative_to(_REPO_ROOT)}",
        )

    def test_the_artalized_pipeline_optimizer_bundle_matches_its_workflow_source(self) -> None:
        fresh = _project_local_workflow(
            _OPTIMIZER_WORKFLOW_SOURCE.read_text(),
            _OPTIMIZER_WORKFLOW_SOURCE,
            _OPTIMIZER_WORKFLOW_PIPELINE,
            _OPTIMIZER_WORKFLOW_NODE_ID,
            _OPTIMIZER_WORKFLOW_BUNDLE_DIR,
        )
        committed = (_OPTIMIZER_WORKFLOW_BUNDLE_DIR / "context.md").read_text()

        assert fresh == committed, _drift_message(
            _OPTIMIZER_WORKFLOW_BUNDLE_DIR / "context.md",
            committed,
            fresh,
            "tools/project_node_bundle.py --workflow "
            f"{_OPTIMIZER_WORKFLOW_SOURCE.relative_to(_REPO_ROOT)} --pipeline "
            f"{_OPTIMIZER_WORKFLOW_PIPELINE.relative_to(_REPO_ROOT)} --node {_OPTIMIZER_WORKFLOW_NODE_ID} --out "
            f"{(_OPTIMIZER_WORKFLOW_BUNDLE_DIR / 'context.md').relative_to(_REPO_ROOT)}",
        )


_NEVER_DIRECTIVES = {
    "advance": "- **NEVER advance past a gate without the gate's condition met.** The three gates "
    "(Discover affirmation, Propose availability + approval, Generate destination + validation) "
    "are non-negotiable.",
    "substitute": "- **NEVER substitute a node type that is not in the schema's allowed enum.** If "
    "the developer's described step does not map to an available node type, surface that as a "
    "missing-node gate failure.",
    "validation": "- **NEVER write a pipeline file that has not passed schema validation.** A "
    "non-validating file is not a starting point; it is a bug.",
    "destination": "- **NEVER pick a destination silently.** It comes from the input or from the "
    "developer.",
    "source": "- **NEVER reference the source of the conversation in the generated YAML.** No "
    'developer name, no timestamp, no "generated by" comment, no chat IDs.',
    "auto_arm": "- **NEVER auto-arm the generated pipeline.** `auto_start: false` is the default "
    "unless the developer explicitly asks otherwise.",
}

#: The workflow document's eight Discover-phase dimensions, each as the
#: phrase that identifies it.
_DISCOVER_DIMENSIONS = {
    "purpose": "- **Purpose**: in one sentence, what does the pipeline accomplish?",
    "trigger": "- **Trigger**: how is it triggered? (server-scheduled, manual via UI, file-watch, "
    "webhook, downstream of another pipeline, etc.)",
    "inputs": "- **Inputs**: what data enters the pipeline at trigger time? (named literal, file "
    "path, prior pipeline output, etc.)",
    "outputs": "- **Outputs**: what does the pipeline produce, and where does it go? (file under "
    "`.artalized/...`, posted to a channel, returned to the trigger caller, etc.)",
    "hitl": "- **Human-in-the-loop points**: which steps require a human decision and which are "
    "fully agentic?",
    "parallelism": "- **Parallelism**: are any steps independent and reviewable in parallel "
    "(fan-out candidates)?",
    "context": "- **Persistent context**: are there project principles, invariants, or shared "
    "documents every LLM node in the pipeline should see? They reach a node as declared "
    "instruction content, never through an ambient session (see the handbook's "
    "`#agent-session-context`).",
    "failure": "- **Failure handling**: which steps must hard-fail the pipeline vs. produce a "
    "warning?",
}

#: The Phase 5 "Verify completion criteria" checks -- the Definition-of-Done
#: shaped list finding 9b's hand-copy also lost items from.
_DOD_CHECKS = {
    "no_tracking": "- [ ] The YAML written in Phase 4 contains no source-tracking content: no "
    'developer name, no timestamp comment, no "generated by this workflow" annotation, no '
    "reference back to this conversation.",
    "content_derived_id": "- [ ] The YAML's `pipeline.id` is content-derived (matches the role of "
    "the pipeline). When the input names a destination, it is that file's name without the "
    "extension.",
    "no_partial_files": "- [ ] No partial files (`.tmp-*` siblings) remain in the destination "
    "directory.",
}


def _delete_line(text: str, line: str) -> str:
    """Return ``text`` with the one line equal to ``line`` removed.

    Asserts the line is found exactly once first. A future reword of the
    authored source would otherwise silently turn the deletion into a no-op,
    which would make the regression test that calls this vacuous rather than
    failing loudly the way the freshness guard's own rules demand.
    """
    lines = text.splitlines(keepends=True)
    matches = [index for index, candidate in enumerate(lines) if candidate.strip() == line]
    assert len(matches) == 1, f"expected exactly one line matching {line!r}, found {len(matches)}"
    del lines[matches[0]]
    return "".join(lines)


class TestFinding9bIsReproduced:
    """Group 3 (AC-004): the drift check is demonstrated to catch finding 9b's loss
    shape, not merely asserted to.

    Finding 9b's hand-copy silently dropped three kinds of content: a `NEVER`
    directive, a Discover dimension, and a Definition-of-Done check. Each test
    below deletes one instance of one of those three shapes from a *copy* of
    the authored source, projects the mutated copy, and asserts the deleted
    text is gone from the projection while its siblings of the same kind
    survive -- proving the check would have caught that specific loss, not
    just that two files differ for some reason.
    """

    def test_a_deleted_never_directive_is_caught(self) -> None:
        mutated_source = _delete_line(_WORKFLOW_SOURCE.read_text(), _NEVER_DIRECTIVES["auto_arm"])
        projected = _project_workflow(mutated_source)
        committed = (_WORKFLOW_BUNDLE_DIR / "context.md").read_text()

        assert projected != committed
        assert "NEVER auto-arm the generated pipeline" not in projected
        for key, directive in _NEVER_DIRECTIVES.items():
            if key == "auto_arm":
                continue
            assert directive in projected, f"the surviving directive {key!r} was also lost"

    def test_a_deleted_discover_dimension_is_caught(self) -> None:
        mutated_source = _delete_line(
            _WORKFLOW_SOURCE.read_text(), _DISCOVER_DIMENSIONS["parallelism"]
        )
        projected = _project_workflow(mutated_source)
        committed = (_WORKFLOW_BUNDLE_DIR / "context.md").read_text()

        assert projected != committed
        assert "**Parallelism**" not in projected
        for key, dimension in _DISCOVER_DIMENSIONS.items():
            if key == "parallelism":
                continue
            assert dimension in projected, f"the surviving dimension {key!r} was also lost"

    def test_a_deleted_definition_of_done_check_is_caught(self) -> None:
        mutated_source = _delete_line(_WORKFLOW_SOURCE.read_text(), _DOD_CHECKS["no_partial_files"])
        projected = _project_workflow(mutated_source)
        committed = (_WORKFLOW_BUNDLE_DIR / "context.md").read_text()

        assert projected != committed
        assert "No partial files" not in projected
        for key, check in _DOD_CHECKS.items():
            if key == "no_partial_files":
                continue
            assert check in projected, f"the surviving check {key!r} was also lost"


class TestNoResidueAndNoSideEffects:
    """Group 4 (AC-007): a projected bundle carries no authoring-layer residue,
    and running this module's checks changes nothing on disk.
    """

    #: Frontmatter keys that belong to the authored workflow document, never
    #: to the agent-facing bundle it projects into.
    _FRONTMATTER_KEYS = (
        "routing-group",
        "intents:",
        "classification:",
        "requires_user_input",
        "workflow-id",
    )

    #: The sections this bundle's source declares excluded -- must never
    #: appear in the projection, at any heading level.
    _EXCLUDED_HEADINGS = ("Workflow Identification", "Related Workflows")

    @pytest.mark.parametrize("bundle_dir", _BUNDLE_DIRS, ids=lambda p: p.name)
    def test_no_source_frontmatter_or_routing_metadata_survives(self, bundle_dir: Path) -> None:
        bundle = (bundle_dir / "context.md").read_text()
        for key in self._FRONTMATTER_KEYS:
            # A frontmatter key opens a line; the same word inside a sentence of an agent's brief is prose.
            assert not re.search(rf"^{re.escape(key)}", bundle, re.MULTILINE), (
                f"{bundle_dir / 'context.md'} still names frontmatter key {key!r}"
            )

    @pytest.mark.parametrize("bundle_dir", _BUNDLE_DIRS, ids=lambda p: p.name)
    def test_no_excluded_section_heading_survives_at_any_level(self, bundle_dir: Path) -> None:
        bundle = (bundle_dir / "context.md").read_text()
        for heading in self._EXCLUDED_HEADINGS:
            assert not re.search(rf"^#+ {re.escape(heading)}$", bundle, re.MULTILINE), (
                f"{bundle_dir / 'context.md'} still carries the excluded section {heading!r}"
            )

    def test_every_non_excluded_source_heading_survives_demoted(self) -> None:
        """The completeness half of the exclusion contract (workflow-sourced bundle):
        excluding a name drops exactly that section, and carries every other one."""
        source_headings = re.findall(r"^## (.+)$", _WORKFLOW_SOURCE.read_text(), re.MULTILINE)
        bundle = (_WORKFLOW_BUNDLE_DIR / "context.md").read_text()

        carried = [heading for heading in source_headings if heading not in self._EXCLUDED_HEADINGS]
        assert carried, "the source declares no non-excluded top-level heading to check"
        for heading in carried:
            assert f"### {heading}" in bundle, f"{heading!r} is missing from the projected bundle"

    @pytest.mark.parametrize("bundle_dir", _BUNDLE_DIRS, ids=lambda p: p.name)
    def test_no_unresolved_marker_remains(self, bundle_dir: Path) -> None:
        bundle = (bundle_dir / "context.md").read_text()
        assert "{{" not in bundle
        assert "<!-- acme:" not in bundle
        assert bundle.count("<!-- BEGIN AUTHOR-SUPPLIED") == bundle.count(
            "<!-- END AUTHOR-SUPPLIED"
        )

    @pytest.mark.parametrize("bundle_dir", _BUNDLE_DIRS, ids=lambda p: p.name)
    def test_the_projected_bundle_carries_neither_fixed_marker(self, bundle_dir: Path) -> None:
        """REQ-EXTENSION-027 AC-001/AC-002: a projected bundle carries only its own
        AUTHOR-SUPPLIED region -- the two FIXED MCP segments are composed around it
        at dispatch time (``artalized_pipeline.agent_mcp_segments.compose_bundle_context``),
        never written into the committed ``context.md``. A bundle that still carried
        a FIXED marker here would silently double the segment once
        ``_load_node_bundle_context`` composed its own copy around it.
        """
        bundle = (bundle_dir / "context.md").read_text()
        assert "<!-- BEGIN FIXED" not in bundle, (
            f"{bundle_dir / 'context.md'} still carries a FIXED marker"
        )
        assert "<!-- END FIXED" not in bundle, (
            f"{bundle_dir / 'context.md'} still carries a FIXED marker"
        )

    @pytest.mark.parametrize("bundle_dir", _BUNDLE_DIRS, ids=lambda p: p.name)
    def test_composing_the_bundle_at_dispatch_yields_both_fixed_segments(
        self, bundle_dir: Path
    ) -> None:
        """The dispatch-time composition this projection now relies on actually
        restores what it stopped emitting: ``runner._load_node_bundle_context``
        calls ``compose_bundle_context`` on exactly this text."""
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
        from artalized_pipeline.agent_mcp_segments import compose_bundle_context

        bundle = (bundle_dir / "context.md").read_text()
        composed = compose_bundle_context(bundle, interactive=True)

        assert "<!-- BEGIN FIXED: MCP INPUT SEGMENT" in composed
        assert "<!-- BEGIN FIXED: MCP OUTPUT SEGMENT" in composed

    @pytest.mark.parametrize("bundle_dir", _BUNDLE_DIRS, ids=lambda p: p.name)
    def test_the_author_supplied_region_names_no_mcp_tool(self, bundle_dir: Path) -> None:
        """One statement of the contract: the fixed segments name every MCP call,
        so the generated region must name none of them (reuses the template's own
        tool list rather than restating it)."""
        bundle = (bundle_dir / "context.md").read_text()
        middle = _segment(
            bundle, "<!-- BEGIN AUTHOR-SUPPLIED", "<!-- END AUTHOR-SUPPLIED: AGENT LOGIC -->"
        )

        named = [tool for tool in MCP_TOOL_NAMES if tool in middle]
        assert named == [], (
            f"{bundle_dir / 'context.md'} names MCP tool(s) {named} outside the fixed segments"
        )

    def test_running_this_module_writes_to_neither_committed_bundle(self) -> None:
        """The freshness guard's own rule: fail loudly, never repair. Placed last in
        this module so it re-asserts the import-time snapshot after every other
        test here has run -- a check that silently rewrote a committed bundle as a
        side effect would hide the very drift it exists to surface."""
        for bundle_dir in _BUNDLE_DIRS:
            current = (bundle_dir / "context.md").read_bytes()
            assert current == _COMMITTED_BYTES_AT_IMPORT[bundle_dir], (
                f"{bundle_dir / 'context.md'} was modified by this test run"
            )


class TestTheAgentPromptGivesNoNarration:
    """The agent-prompt template states the no-narration rule once."""

    def test_render_agent_logic_carries_the_no_narration_sentence_once(self) -> None:
        rendered = render_agent_logic(
            BundleSource(
                source_ref="the `demo` workflow",
                regenerate_with="tools/project_node_bundle.py",
                role="Summarise the change.",
                input_keys=[],
                outputs=[("summary", "One line.")],
                body="Do the thing.",
            )
        )

        assert rendered.count(NO_NARRATION_INSTRUCTION) == 1
