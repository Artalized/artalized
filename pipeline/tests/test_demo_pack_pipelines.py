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

"""Runnability guard for every pipeline the demo's packs register (bug-006).

`demo/register.sh` installs whole packs rather than an enumerated pipeline list,
so a pipeline a pack gains is registered in the demo with no change to any
script -- and, before this guard existed, with nothing checking that it can
actually run. Five such tiles shipped broken: `noop-test` referenced its scripts
by their source-tree path (which the engine resolves as an inline shell body,
exit 127), and the four acme lifecycle pipelines had no binding file at
all, so startup validation refused to start them.

Five invariants close that gap, all asserted against a workspace deployed the
way `demo/setup.sh` deploys one:

1. **Every contract resolves.** A pipeline with an agent or agent_router node must
   resolve every declared contract and an `ai_tool` -- through the binding for
   its effective profile where it ships one, and otherwise implicitly, to
   `<pack>:<contract>` with the tool from the pack manifest. Each resolved
   reference must point at something that exists: a node bundle for a real
   `ai_tool`, a mock workflow file for the mock agent.
2. **Every file-reference `script:` exists.** The engine rebases a relative
   `script:` against the workspace root only when a file is there; otherwise it
   silently runs the value as a shell command. A path-shaped value that does not
   exist in the deployed workspace is therefore a dead node, not a syntax error,
   and only an existence check catches it.
3. **Every declared input is readable, and every input the brief reads is
   declared.** An agent's only channel to a resolved `input:` entry is the MCP
   `read_input` tool -- `_build_llm_command` inlines the pipeline context, the
   node bundle's brief, the node's `prompt:` and its `additional_context:`, and
   nothing else, and `upstream_input` is ignored for real AI tools. A brief that
   describes its input in prose but never instructs the call leaves the agent
   reading nothing; a brief that reads a key the node does not declare gets a
   structured `input_not_found` error. Both produce a turn that did nothing and
   a node the pipeline reports as a success.
4. **A trigger-time input has a surface that can carry it.** Only an `inputs:`
   entry with `source: external` is offered to the caller at trigger time; a
   `variables:` entry is seeded from its own declared value and nothing else.
   Wiring a node to a `variables:` key declared empty therefore hands it an
   empty string on every run, no matter what the caller passes.
5. **A script that imports the platform declares its interpreter.** A shipped
   `script:` file importing an `artalized_*` module needs `interpreter:
   platform`; an installed server's `python3` cannot import it
   (REQ-PIPELINE-139).

The pack list is read from `demo/register.sh` rather than restated here, so the
guard follows the demo instead of drifting from it.
"""

import re
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.agent_mcp_segments import compose_bundle_context
from artalized_pipeline.binding import (
    BindingValidationError,
    list_binding_profiles,
    load_binding,
    mock_workflow_exists,
    pack_manifest_ai_tool,
    parse_pack_workflow,
)
from artalized_pipeline.contract import node_directory
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.pack_resolution import resolve_pack_address
from artalized_pipeline.script_interpreter import imported_platform_modules, script_file

# Root of the Artalized repository -- two levels above pipeline/tests/.
REPO_ROOT = Path(__file__).parent.parent.parent

_REGISTER_SCRIPT = REPO_ROOT / "demo" / "register.sh"

# The engine's mock executable: its references are `mock:<name>` and resolve to
# `mock-workflows/<name>.yaml`, never to a node bundle.
_MOCK_AI_TOOL = "artalized-mock-agent"

# Node types that resolve a contract through the active binding.
_CONTRACT_NODE_TYPES = ("agent", "agent_router")

# Suffixes that mark a `script:` value as a reference to a script file rather
# than an inline shell body.
_SCRIPT_FILE_SUFFIXES = (".py", ".sh")


def _demo_packs() -> list[str]:
    """Return the first-party pack names `demo/register.sh` installs.

    Parsed from the script's `DEMO_PACKS=( ... )` array so the guard covers
    exactly what the demo installs, with no second list to keep in sync. Only
    the packs this repository ships are kept: a pack the demo installs from a
    signed release (git-ops, github-ops, REQ-PACK-024) is not in this tree, and
    its own repository runs these runnability checks against its pipelines.
    """
    text = _REGISTER_SCRIPT.read_text()
    match = re.search(r"^DEMO_PACKS=\((.*?)\)", text, re.MULTILINE | re.DOTALL)
    assert match, f"DEMO_PACKS array not found in {_REGISTER_SCRIPT}"
    named = [
        line.strip()
        for line in match.group(1).splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    return [pack for pack in named if (REPO_ROOT / "packs" / pack).is_dir()]


DEMO_PACKS = _demo_packs()


@pytest.fixture(scope="module")
def demo_workspace(tmp_path_factory) -> Path:
    """Deploy the demo's packs into a workspace shaped like `demo/setup.sh`'s.

    `demo/setup.sh` installs the packs and also copies `demo/scripts/` into the
    workspace, which is where the reference pack's watchdog pipeline resolves
    its `demo/scripts/*.py` nodes from. Both steps are mirrored so the script
    existence check sees the same tree the demo does.
    """
    workspace = tmp_path_factory.mktemp("demo-workspace")
    for pack in DEMO_PACKS:
        deploy_pack(REPO_ROOT, pack, workspace)
    shutil.copytree(REPO_ROOT / "demo" / "scripts", workspace / "demo" / "scripts")
    return workspace


def _pack_pipelines(workspace: Path, pack: str) -> list[Path]:
    pipelines_dir = workspace / ".artalized" / "packs-fetched" / pack / "pipelines"
    if not pipelines_dir.is_dir():
        return []
    return sorted(pipelines_dir.glob("*.yaml"))


def _pipeline_ids(workspace: Path) -> list[tuple[str, str]]:
    """Return every `(pack, pipeline_stem)` pair the demo's packs register."""
    return [(pack, path.stem) for pack in DEMO_PACKS for path in _pack_pipelines(workspace, pack)]


def _load_pipeline(workspace: Path, pack: str, stem: str) -> dict:
    path = workspace / ".artalized" / "packs-fetched" / pack / "pipelines" / f"{stem}.yaml"
    return yaml.safe_load(path.read_text())["pipeline"]


def _nodes(pipeline: dict) -> dict:
    return pipeline.get("nodes") or {}


def _declared_contracts(pipeline: dict, *, node_types=_CONTRACT_NODE_TYPES) -> set[str]:
    """Return the contract names declared by nodes of the given types."""
    return {
        node["contract"]
        for node in _nodes(pipeline).values()
        if node.get("type") in node_types and node.get("contract")
    }


def _script_file_reference(script: str) -> str | None:
    """Return the referenced script path, or None for an inline shell body.

    A file reference is a single-line value whose first token looks like a path
    to a script file. Inline bodies (`echo ...`, a pipe chain, a multi-line
    block) have no such first token and are returned as None -- they are run by
    the shell relative to the execution CWD and have no file to check.
    """
    if "\n" in script.strip():
        return None
    first_token = script.strip().split()[0] if script.strip() else ""
    if not first_token.endswith(_SCRIPT_FILE_SUFFIXES):
        return None
    return first_token


# A brief's fixed MCP segments are copied verbatim from
# `packs/_templates/hitl-agent.workflow.md` and carry an ILLUSTRATIVE
# `read_input` block naming keys no particular node declares. Only the
# author-supplied region states what this node actually reads, so the
# brief-reads-what-the-node-declares direction is checked with the fixed
# regions removed.
_FIXED_SEGMENT_RE = re.compile(r"<!--\s*BEGIN FIXED:.*?<!--\s*END FIXED:[^>]*-->", re.DOTALL)

# `read_input(name="<key>")` as the briefs write it.
_READ_INPUT_CALL_RE = re.compile(r"read_input\(\s*name\s*=\s*[\"']([^\"']+)[\"']")

# The fixed MCP input segment's own generic instruction: read every key the
# injected I/O manifest names, rather than a literal `read_input(name=...)`
# call per key. Its presence marks a brief that reaches every declared key
# through that generic mechanism, not through a per-key literal call -- the
# authored (non-fixed) region only needs to *name* the key, exactly as
# `test_agent_logic_is_node_specific_and_call_free` in test_hitl_agent_template.py
# requires that region to stay free of literal MCP tool calls.
_GENERIC_PER_KEY_READ_MARKER = "the I/O manifest injected into your prompt names them"

# A `${...}` reference, used to tell an inlined value from a `read_input`-only one.
_EXPRESSION_RE = re.compile(r"\$\{([^}]+)\}")

# A node's own `upstream_output` wired to nothing but its chain predecessor's raw
# output (`${nodes.<id>.output}`) -- the HITL template's own chain-continuity
# convention, not a value the source fragment's declared input contract names.
# No acme fragment body ever mentions it (there is nothing in the
# fragment for it to trace to), so a node keyed this way is exempted from the
# "the authored region must name it" tier below the same way an inlined value
# is: the key still reaches the node (the engine always resolves it), there is
# simply no fragment-sourced text for a generated brief to name it in.
_CHAIN_UPSTREAM_OUTPUT_RE = re.compile(r"^\$\{nodes\.(?P<node>[^.{}]+)\.(?P<channel>[^.{}]+)\}$")


def _is_chain_upstream_output(value: str, pipeline: dict) -> bool:
    """True when a node's ``upstream_output`` is nothing but a chain edge.

    Two shapes qualify. The plain one is a predecessor's raw ``output``
    channel. The other is one branch channel of an ``agent_router`` node: a node
    entered through a branch of a mode selector reads that channel exactly the
    way an ordinary node reads ``output``, and an agent_router node's channels are
    branch keys rather than values, so there is no fragment-sourced text for a
    generated brief to name either.
    """
    match = _CHAIN_UPSTREAM_OUTPUT_RE.match(value)
    if match is None:
        return False
    if match.group("channel") == "output":
        return True
    upstream = _nodes(pipeline).get(match.group("node")) or {}
    return upstream.get("type") == "agent_router"


def _agent_nodes(pipeline: dict) -> dict[str, dict]:
    return {
        node_id: node for node_id, node in _nodes(pipeline).items() if node.get("type") == "agent"
    }


@dataclass(frozen=True)
class _Resolution:
    """What startup resolution yields for one pipeline: its tool and references."""

    ai_tool: str
    references: dict[str, str]


def _resolve(workspace: Path, pack: str, pipeline: dict) -> _Resolution:
    """Mirror the engine's startup resolution for a deployed pack pipeline.

    An explicit binding entry wins; a contract with no entry -- because the
    pipeline ships no binding profile, or because the profile omits it --
    resolves to `<pack>:<contract>` with the tool taken from the pack manifest.
    Mirrored rather than imported because the engine's resolver mutates a parsed
    config, while these guards read the deployed files directly.

    `ai_tool` falls back to the pack manifest not only when the pipeline ships
    no binding at all, but also when the binding it ships omits `ai_tool`
    (REQ-PIPELINE-069): a binding declares only what it changes, so one that
    exists solely to carry a runtime value never has to restate the tool the
    manifest already declares.

    Raises:
        BindingValidationError: If a shipped binding file cannot be loaded.
    """
    pipeline_id = pipeline["id"]
    profile = pipeline.get("binding_profile", "default")
    binding = (
        load_binding(workspace, pipeline_id, profile, own_pack=pack)
        if list_binding_profiles(workspace, pipeline_id, own_pack=pack)
        else None
    )
    references = {
        contract: (binding.resolve.get(contract) if binding else None) or f"{pack}:{contract}"
        for contract in _declared_contracts(pipeline)
    }
    ai_tool = (binding.ai_tool if binding else None) or (
        pack_manifest_ai_tool(workspace, pack) or ""
    )
    return _Resolution(ai_tool=ai_tool, references=references)


def _node_brief(workspace: Path, resolution: _Resolution, node: dict) -> Path | None:
    """Return the node bundle's `context.md`, or None when there is none to check.

    None covers the cases the brief invariants cannot speak about: a node with
    no contract (an inline-prompt node) and a mock-agent run, whose reference
    resolves to a scripted workflow file rather than to a bundle with a brief.
    """
    contract = node.get("contract")
    if not contract or resolution.ai_tool == _MOCK_AI_TOOL:
        return None
    reference = resolution.references.get(contract)
    if not reference:
        return None
    return node_directory(workspace, reference) / "context.md"


def _inlined_prompt_text(node: dict) -> str:
    """Return the node surfaces the engine inlines into the prompt verbatim."""
    return "\n".join(str(node.get(field) or "") for field in ("prompt", "additional_context"))


def _brief_read_input_keys(brief_text: str) -> set[str]:
    """Return the keys the author-supplied part of a brief instructs reading."""
    authored = _FIXED_SEGMENT_RE.sub("", brief_text)
    return set(_READ_INPUT_CALL_RE.findall(authored))


def _pipeline_scope_key(value: str) -> str | None:
    """Return the `<key>` of a lone `${pipeline.<key>}` value, else None."""
    expressions = _EXPRESSION_RE.findall(value)
    if len(expressions) != 1:
        return None
    scope, _, rest = expressions[0].partition(".")
    return rest if scope == "pipeline" and rest else None


def _pytest_ids(pairs: list[tuple[str, str]]) -> list[str]:
    return [f"{pack}/{stem}" for pack, stem in pairs]


# Collected once at import time: the parametrize decorators need the pipeline
# list before any fixture runs, so this deploys into its own throwaway tree.
def _collect_pipelines() -> list[tuple[str, str]]:
    workspace = Path(tempfile.mkdtemp(prefix="demo-pack-collect-"))
    try:
        for pack in DEMO_PACKS:
            deploy_pack(REPO_ROOT, pack, workspace)
        return _pipeline_ids(workspace)
    finally:
        shutil.rmtree(workspace, ignore_errors=True)


PACK_PIPELINES = _collect_pipelines()


class TestEveryDemoPackPipelineResolvesItsBinding:
    """A registered pipeline with agent/agent_router nodes must resolve every contract."""

    def test_the_demo_installs_at_least_one_pack(self):
        assert DEMO_PACKS, "demo/register.sh installs no packs"

    def test_every_pack_ships_at_least_one_pipeline(self):
        assert PACK_PIPELINES, "the demo's packs register no pipelines at all"

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_binding_resolves_every_declared_contract(self, pack, stem, demo_workspace):
        pipeline = _load_pipeline(demo_workspace, pack, stem)
        contracts = _declared_contracts(pipeline)
        contract_node_ids = [
            node_id
            for node_id, node in _nodes(pipeline).items()
            if node.get("type") in _CONTRACT_NODE_TYPES
        ]
        if not contract_node_ids:
            pytest.skip(f"{pack}/{stem} declares no agent or agent_router node")

        try:
            resolution = _resolve(demo_workspace, pack, pipeline)
        except BindingValidationError as exc:
            pytest.fail(f"{pack}/{stem} is registered by the demo but cannot start: {exc}")

        missing = sorted(contracts - set(resolution.references))
        assert not missing, f"{pack}/{stem} resolves no reference for contract(s) {missing}"
        assert resolution.ai_tool, (
            f"{pack}/{stem} resolves no ai_tool: it ships no binding profile and "
            f"pack '{pack}' declares no 'ai_tool' in manifest.json"
        )

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_every_resolved_reference_exists(self, pack, stem, demo_workspace):
        """A mapped contract must point at a real agent brief (or a mock workflow).

        Directory existence alone proves nothing: `deploy_pack` creates
        `nodes/<name>/` for every `contracts/<name>.json` the pack ships, so a
        node bundle with no brief still passes the engine's startup check. What
        the runner actually needs is the bundle's `context.md` -- absent it, the
        invocation degrades to a `/<name>` slash command that the pack does not
        ship and cannot guarantee exists in the target workspace, and the agent
        turn is a no-op the pipeline reports as a success.

        Agent router nodes are excluded from the brief requirement: the runner builds
        their prompt from the node's own `additional_context` and the branch
        keys (`build_agent_router_prompt`) and never reads a node bundle.
        """
        pipeline = _load_pipeline(demo_workspace, pack, stem)
        contracts = _declared_contracts(pipeline, node_types=("agent",))
        if not contracts:
            pytest.skip(f"{pack}/{stem} declares no agent contract")

        resolution = _resolve(demo_workspace, pack, pipeline)

        for contract in sorted(contracts):
            reference = resolution.references[contract]
            # Raises when the value is not `<pack>:<workflow>` -- the malformed
            # case the engine rejects at startup, surfaced here as a failure.
            _, name = parse_pack_workflow(reference)
            if resolution.ai_tool == _MOCK_AI_TOOL:
                assert mock_workflow_exists(demo_workspace, name, own_pack=pack), (
                    f"{pack}/{stem}: contract '{contract}' resolves to "
                    f"'{reference}' but .artalized/mock-workflows/{name}.yaml "
                    f"is missing"
                )
                continue
            directory = node_directory(demo_workspace, reference)
            assert directory.is_dir(), (
                f"{pack}/{stem}: contract '{contract}' resolves to "
                f"'{reference}' but node bundle {directory} is missing"
            )
            brief = directory / "context.md"
            assert brief.is_file() and brief.read_text().strip(), (
                f"{pack}/{stem}: contract '{contract}' resolves to "
                f"'{reference}' but that node bundle ships no context.md, so "
                f"the agent is invoked with a '/{name}' slash command the pack "
                f"does not ship"
            )


class TestEveryDemoPackAgentBriefWiresItsInput:
    """A brief must instruct the one call by which its input can arrive.

    `_build_llm_command` assembles an agent's prompt from the pipeline
    `context:`, the node bundle's `context.md`, the node's `prompt:` and its
    `additional_context:`. A resolved `input:` entry is in none of them: the
    engine persists it under `nodes.<id>.input.<param>` and the MCP `read_input`
    tool is the only thing that reads it back. `upstream_input` is not a
    fallback either -- it feeds the built-in `noop` tool and is ignored for real
    AI tools, and the `--resume` shared-session route is closed for any node
    declaring `context: fresh`.

    So a brief that describes its input in prose and never names `read_input`
    hands the agent nothing, and the agent takes whatever "input was empty"
    branch the brief gives it while the node reports success -- the same
    green-run-that-did-nothing the bundle-existence check above was added to
    prevent, one level further in.
    """

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_every_declared_input_key_is_read_by_the_brief(self, pack, stem, demo_workspace):
        """A brief that enumerates its reads must enumerate every declared key.

        Both directions of this invariant read the *authored* part of a brief and
        ignore the FIXED MCP segments, which is the only way the pair can agree
        about the same file. The fixed segment includes a worked
        `read_input(name="upstream_output")` example that it explicitly labels an
        illustration; matching it counted boilerplate as compliance and left this
        guard unable to fail for any node keyed on `upstream_output` or
        `target_language` -- which every pack brief inherits.

        The rule has three tiers, strongest first. A brief that names even one
        `read_input` has opted into being explicit, so every declared key must be
        among the calls it names -- the same opting-in the sibling below holds a
        brief to from the other direction. A brief that names none relies on the
        fixed segment's generic "read every key the Agent Logic section names"
        instruction, which is a genuine instruction, so it is enough for the
        authored region to name the key. A brief carrying neither has to spell
        the literal call out itself. A node whose `upstream_output` carries
        nothing but its chain predecessor's raw output is exempt from every
        tier -- see `_CHAIN_UPSTREAM_OUTPUT_RE`.

        A node declaring `interpolate_inputs: true` (REQ-PIPELINE-065) is outside
        the invariant altogether: the engine embeds every resolved `input:` key in
        the prompt's I/O manifest (`runner.py::_build_io_manifest`) and drops the
        `read_input` instruction, so `read_input` is not the channel its input
        arrives on and there is no call for the brief to name.
        """
        pipeline = _load_pipeline(demo_workspace, pack, stem)
        agents = _agent_nodes(pipeline)
        if not agents:
            pytest.skip(f"{pack}/{stem} declares no agent node")

        resolution = _resolve(demo_workspace, pack, pipeline)

        checked = 0
        for node_id, node in sorted(agents.items()):
            input_map = node.get("input") or {}
            brief = _node_brief(demo_workspace, resolution, node)
            if not input_map or brief is None or not brief.is_file():
                continue
            if node.get("interpolate_inputs") is True:
                continue
            # Composed the same way dispatch composes it (REQ-EXTENSION-027
            # AC-001): a committed bundle no longer carries the FIXED segments
            # itself, but this check's generic-instruction tier below depends
            # on the fixed segment's own marker text, which only exists once
            # composed -- exactly what the agent actually sees at runtime.
            brief_text = compose_bundle_context(
                brief.read_text(), interactive=bool(node.get("interactive"))
            )
            # Read the authored logic only, via the same helper the sibling
            # uses. The FIXED segment carries a worked example naming
            # `upstream_output` and `target_language` -- and labels itself "an
            # illustration, not this node's declaration" -- so searching the
            # whole brief matched boilerplate and the guard could not fail for
            # any node keyed on either name.
            authored_keys = _brief_read_input_keys(brief_text)
            inlined = _inlined_prompt_text(node)
            generic_per_key_read = _GENERIC_PER_KEY_READ_MARKER in brief_text
            authored_text = _FIXED_SEGMENT_RE.sub("", brief_text)
            for key, value in sorted(input_map.items()):
                # A key whose resolved expression is also inlined into the
                # prompt (`git-commit`'s agent_plan does this with the staged
                # diff) reaches the agent without an MCP call, so it needs no
                # `read_input` instruction.
                if str(value) and str(value) in inlined:
                    continue
                if key == "upstream_output" and _is_chain_upstream_output(str(value), pipeline):
                    continue
                checked += 1
                if authored_keys:
                    # The brief enumerates its own reads, so it has opted out of
                    # the fixed segment's generic instruction and every declared
                    # key has to appear among the calls it names.
                    assert key in authored_keys, (
                        f"{pack}/{stem} node '{node_id}': declares input '{key}', and "
                        f"{brief.name}'s authored logic names read_input for "
                        f"{sorted(authored_keys)} but not for '{key}'. A brief that "
                        f"enumerates its reads has opted out of the fixed segment's "
                        f"generic instruction, so an unnamed key is never read and the "
                        f"node still reports success"
                    )
                elif generic_per_key_read:
                    # A brief built from the HITL agent template carries the fixed
                    # segment's generic "read_input for every key the Agent Logic
                    # section names" instruction rather than a per-key literal
                    # call -- that region is deliberately call-free (see
                    # test_hitl_agent_template.py). Such a brief satisfies this
                    # check by naming the key in its authored (non-fixed) region.
                    assert re.search(rf"\b{re.escape(key)}\b", authored_text), (
                        f"{pack}/{stem} node '{node_id}': declares input '{key}' "
                        f"but {brief.name}'s authored region never names it, so "
                        f"the fixed segment's generic read_input instruction has "
                        f"no key to read"
                    )
                else:
                    # No enumeration and no generic instruction: the authored
                    # region has to carry the literal call itself. Scanned over
                    # the authored region rather than the whole brief so the
                    # fixed segment's illustration cannot stand in for it.
                    assert f'read_input(name="{key}")' in authored_text, (
                        f"{pack}/{stem} node '{node_id}': declares input '{key}' but "
                        f'{brief.name} never instructs read_input(name="{key}"). '
                        f"read_input is the only channel that carries a resolved "
                        f"input to a real AI tool, so the agent runs with no input "
                        f"and the node still reports success"
                    )
        if not checked:
            pytest.skip(
                f"{pack}/{stem} has no agent brief instructing read_input for a declared key"
            )

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_every_input_the_brief_reads_is_declared_by_the_node(self, pack, stem, demo_workspace):
        """The reverse direction: a brief cannot promise input the node lacks.

        `read_input` on a key the node never declared returns a structured
        `input_not_found` error, so a brief written against a key the pipeline
        forgot to wire -- or against the contract's `input` label rather than
        the node's parameter key -- produces a run that can never obtain what
        the brief says it receives.
        """
        pipeline = _load_pipeline(demo_workspace, pack, stem)
        agents = _agent_nodes(pipeline)
        if not agents:
            pytest.skip(f"{pack}/{stem} declares no agent node")

        resolution = _resolve(demo_workspace, pack, pipeline)

        checked = 0
        for node_id, node in sorted(agents.items()):
            brief = _node_brief(demo_workspace, resolution, node)
            if brief is None or not brief.is_file():
                continue
            read_keys = _brief_read_input_keys(brief.read_text())
            if not read_keys:
                continue
            checked += 1
            declared = set((node.get("input") or {}).keys())
            missing = sorted(read_keys - declared)
            assert not missing, (
                f"{pack}/{stem} node '{node_id}': {brief.name} instructs "
                f"read_input for {missing}, but the node declares "
                f"{sorted(declared) or 'no input at all'} -- every run gets an "
                f"input_not_found error instead of the value the brief promises"
            )
        if not checked:
            pytest.skip(f"{pack}/{stem} has no agent brief instructing read_input")


class TestEveryDemoPackTriggerInputCanBeSupplied:
    """A value promised at trigger time needs an external input to carry it.

    The launcher builds its form from `scan_pipeline_inputs`, which reads the
    top-level `inputs:` block alone, and only a `source: external` entry is
    collected from the triggering caller. A `variables:` entry is seeded from
    its own declared value: wiring a node to one declared as the empty string
    means the node resolves an empty string on every run, whatever the caller
    intended -- the pipeline advertises a knob it has no surface for.
    """

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_empty_pipeline_variables_are_not_wired_into_nodes(self, pack, stem, demo_workspace):
        pipeline = _load_pipeline(demo_workspace, pack, stem)
        variables = pipeline.get("variables") or {}
        empty_variables = {key for key, value in variables.items() if not str(value or "").strip()}
        if not empty_variables:
            pytest.skip(f"{pack}/{stem} declares no empty pipeline variable")

        for node_id, node in sorted(_nodes(pipeline).items()):
            for param, value in sorted((node.get("input") or {}).items()):
                key = _pipeline_scope_key(str(value))
                assert key not in empty_variables, (
                    f"{pack}/{stem} node '{node_id}': param '{param}' reads "
                    f"'${{pipeline.{key}}}', declared in 'variables:' as an "
                    f"empty string. Only an 'inputs:' entry with "
                    f"'source: external' is supplied at trigger time, so this "
                    f"param resolves to an empty string on every run"
                )


class TestEveryDemoPackScriptReferenceResolves:
    """A path-shaped `script:` must exist, or the engine runs it as shell text."""

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_file_reference_scripts_exist_in_the_workspace(self, pack, stem, demo_workspace):
        pipeline = _load_pipeline(demo_workspace, pack, stem)
        references = {
            node_id: _script_file_reference(node["script"])
            for node_id, node in _nodes(pipeline).items()
            if node.get("script")
        }
        checked = {
            node_id: reference for node_id, reference in references.items() if reference is not None
        }
        if not checked:
            pytest.skip(f"{pack}/{stem} declares no file-reference script node")

        for node_id, reference in sorted(checked.items()):
            resolved = resolve_pack_address(demo_workspace, reference)
            assert resolved is not None and resolved.is_file(), (
                f"{pack}/{stem} node '{node_id}': script '{reference}' does not "
                f"exist in the deployed workspace, so the engine runs it as an "
                f"inline shell body and the node exits 127"
            )


def _bare_invoked_script_basenames(pack: str) -> set[str]:
    """Return the `.py` basenames this pack's own pipelines name directly as a node's `script:`.

    Only these ever run bare, engine-invoked with no arguments at all. A `.py`
    file that lives in the pack's `scripts/` directory but that no pipeline
    names this way is a helper a generated `.sh` wrapper shells out to with
    its own resolved arguments instead (`amend_refusal_checks.py`'s three
    subcommands, invoked with `--existing-tag` by the refusal-check wrappers
    `REFUSAL_CHECK_REGION` emits) -- the engine never invokes it directly, so
    it is out of this guard's scope.
    """
    pipelines_dir = REPO_ROOT / "packs" / pack / "pipelines"
    basenames: set[str] = set()
    if not pipelines_dir.is_dir():
        return basenames
    for pipeline_path in sorted(pipelines_dir.glob("*.yaml")):
        pipeline = yaml.safe_load(pipeline_path.read_text())["pipeline"]
        for node in _nodes(pipeline).values():
            if node.get("type") != "script":
                continue
            reference = _script_file_reference(node.get("script") or "")
            if reference is not None and reference.endswith(".py"):
                basenames.add(Path(reference).name)
    return basenames


class TestEveryDemoPackScriptRunsBare:
    """The engine invokes a script node with no arguments at all.

    `execute_script_node` builds the command from the `script:` value alone --
    a script that declares a required flag exits 2 on every run, which is how
    the noop scripts stayed dead behind a passing pipeline. Their behavioural
    contract is pinned in `test_deploy.py::TestNoopPack`; this guard is the
    static counterpart, applied to every script the demo's packs ship that a
    pipeline actually names as a node's own bare-invoked `script:` value --
    see `_bare_invoked_script_basenames`.
    """

    @pytest.mark.parametrize("pack", DEMO_PACKS)
    def test_pack_scripts_declare_no_required_arguments(self, pack):
        scripts_dir = REPO_ROOT / "packs" / pack / "scripts"
        if not scripts_dir.is_dir():
            pytest.skip(f"pack '{pack}' ships no scripts/ directory")

        bare_invoked = _bare_invoked_script_basenames(pack)
        for script in sorted(scripts_dir.glob("*.py")):
            if script.name not in bare_invoked:
                continue
            assert "add_argument" not in script.read_text(), (
                f"{pack}/scripts/{script.name} parses command-line arguments, "
                f"but the engine invokes a script node bare -- a required "
                f"argument makes every run of the node exit 2"
            )


def _undeclared_platform_scripts(workspace: Path, pipeline: dict) -> list[str]:
    """Return `<node>: <script>` for every platform import without `interpreter: platform`."""
    undeclared = []
    for node_id, node in _nodes(pipeline).items():
        if node.get("type") != "script" or not node.get("script"):
            continue
        path = script_file(workspace, node["script"])
        if path is None or node.get("interpreter") == "platform":
            continue
        if imported_platform_modules(path):
            undeclared.append(f"{node_id}: {node['script']}")
    return undeclared


class TestEveryDemoPackPlatformScriptDeclaresItsInterpreter:
    """Startup refuses such a node on an installed server (REQ-PIPELINE-139)."""

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_platform_scripts_declare_the_platform_interpreter(self, pack, stem, demo_workspace):
        pipeline = _load_pipeline(demo_workspace, pack, stem)

        undeclared = _undeclared_platform_scripts(demo_workspace, pipeline)

        assert not undeclared, f"{pack}/{stem} needs 'interpreter: platform' on {undeclared}"

    def test_an_undeclared_platform_import_is_detected(self, tmp_path):
        (tmp_path / "probe.py").write_text("import artalized_pipeline\n")
        pipeline = {"nodes": {"run": {"type": "script", "script": "probe.py"}}}

        assert _undeclared_platform_scripts(tmp_path, pipeline) == ["run: probe.py"]
