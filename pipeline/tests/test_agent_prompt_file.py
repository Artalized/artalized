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

"""An agent node's prompt sourced from a file through ``prompt_file:``.

Covers the parse-time and startup rules (exclusive with ``prompt:``, agent-only,
an address that resolves nowhere is refused), the execution-time read that hands
the file's contents to the AI tool as the prompt, ``additional_context`` delivery
in every prompt source, the startup error a removed ``script_with_context``
node now produces, and the typed-output-plus-edge-condition form that replaces
its ``outputs:`` routing block.
"""

import json
import uuid
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from artalized_pipeline import generated_packs, pack_resolution
from artalized_pipeline.assistant_backends import (
    AgentInvocation,
    AgentRouterInvocation,
    AssistantBackend,
    BackendCapabilities,
    registered_backend,
)
from artalized_pipeline.engine import (
    NodeHistoryStamper,
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.generated_packs import GenerationError
from artalized_pipeline.pack_resolution import generated_pack_owner
from artalized_pipeline.patched_assets import (
    PatchedCopy,
    find_patched_copy,
    overlay_own_file_path,
    patchable_file_names,
    patched_copy_directory,
    patched_copy_overlay,
)
from artalized_pipeline.replay_executor import ReplayPatch, compute_replay_definition_hashes
from artalized_pipeline.replay_refusal import ReplayRefused
from artalized_pipeline.runner import NodeExecutionError, execute_agent_node
from tests._helpers import (
    make_store,
    minimal_pipeline,
    register,
    write_binding,
    write_model_mapping,
    write_yaml,
)

_PROMPT_ADDRESS = "mypack:prompts/p.md"
_PROMPT_TEXT = "Summarise the release notes in three bullets."


def _write_prompt_file(workspace: Path, text: str | None = _PROMPT_TEXT) -> Path:
    prompts_dir = pack_resolution.authored_pack_root(workspace, "mypack") / "prompts"
    prompts_dir.mkdir(parents=True, exist_ok=True)
    prompt_path = prompts_dir / "p.md"
    if text is not None:
        prompt_path.write_text(text, encoding="utf-8")
    return prompt_path


def _write_agent_pipeline(workspace: Path, node_fields: dict, node_type: str = "agent") -> Path:
    write_model_mapping(workspace)
    write_binding(workspace, "test-pipeline", "default", resolve={}, ai_tool="claude")
    node = {"type": node_type, "input": {"upstream": "${nodes.begin.output}"}, **node_fields}
    return write_yaml(
        workspace,
        minimal_pipeline({"begin": {"type": "start", "run_lane": "main"}, "doer": node}),
    )


def _doer(config):
    return next(node for node in config.nodes if node.id == "doer")


class _CapturingBackend(AssistantBackend):
    """Stand-in assistant backend recording the node each invocation carried."""

    name = "prompt-capture"
    capabilities = BackendCapabilities(
        records_sessions=False, requires_agent_directory=False, execution="subprocess"
    )

    def __init__(self) -> None:
        self.invocations = []

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        self.invocations.append(inv)
        return ("ok", None)

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        raise NotImplementedError


def _execute(config, workspace: Path) -> _CapturingBackend:
    backend = _CapturingBackend()
    with registered_backend(backend):
        execute_agent_node(
            _doer(config),
            replace(config, ai_tool=backend.name),
            workspace,
            {},
            "test-pipeline",
        )
    return backend


class TestPromptFileParsing:
    def test_prompt_file_is_parsed_onto_the_node(self, tmp_path):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})

        node = _doer(load_pipeline_config(pipeline_path))

        assert node.prompt_file == _PROMPT_ADDRESS
        assert node.prompt is None

    def test_prompt_file_satisfies_the_instruction_source_requirement(self, tmp_path):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert _doer(config).prompt_file == _PROMPT_ADDRESS

    def test_prompt_and_prompt_file_together_fail_naming_the_node(self, tmp_path):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(
            tmp_path, {"prompt": "inline", "prompt_file": _PROMPT_ADDRESS}
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "doer" in message
        assert "'prompt' and 'prompt_file' are mutually exclusive" in message

    def test_prompt_file_alongside_contract_is_accepted(self, tmp_path):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(
            tmp_path, {"contract": "some.contract", "prompt_file": _PROMPT_ADDRESS}
        )

        node = _doer(load_pipeline_config(pipeline_path))

        assert node.contract == "some.contract"
        assert node.prompt_file == _PROMPT_ADDRESS

    def test_prompt_file_on_a_script_node_is_refused(self, tmp_path):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(
            tmp_path, {"script": "echo hi", "prompt_file": _PROMPT_ADDRESS}, node_type="script"
        )

        with pytest.raises(PipelineStartupError, match="'prompt_file' is only valid on 'agent'"):
            load_pipeline_config(pipeline_path)

    @pytest.mark.parametrize("bad_value", ["", "   ", 7])
    def test_prompt_file_must_be_a_non_empty_string(self, tmp_path, bad_value):
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": bad_value})

        with pytest.raises(PipelineStartupError, match="'prompt_file' must be a non-empty string"):
            load_pipeline_config(pipeline_path)


class TestPromptFileStartupResolution:
    def test_unresolvable_pack_address_fails_naming_node_and_address(self, tmp_path):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": "mypack:prompts/nope.md"})

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "doer" in message
        assert "mypack:prompts/nope.md" in message

    def test_unresolvable_workspace_path_fails_naming_node_and_address(self, tmp_path):
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": "prompts/missing.md"})

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "doer" in message
        assert "prompts/missing.md" in message

    def test_blank_file_fails_naming_node_and_address(self, tmp_path):
        _write_prompt_file(tmp_path, " \n")
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})

        with pytest.raises(PipelineStartupError, match=f"'doer'.*{_PROMPT_ADDRESS}.*empty"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_workspace_relative_path_resolves(self, tmp_path):
        (tmp_path / "prompts").mkdir()
        (tmp_path / "prompts" / "local.md").write_text(_PROMPT_TEXT)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": "prompts/local.md"})

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert _doer(config).prompt_file == "prompts/local.md"


class TestScriptKeyOnAnAgentNode:
    @pytest.mark.parametrize(
        "source_fields",
        [{}, {"prompt": _PROMPT_TEXT}, {"contract": "some.contract"}],
        ids=["alone", "with_prompt", "with_contract"],
    )
    def test_script_on_an_agent_node_fails_naming_prompt_file(self, tmp_path, source_fields):
        pipeline_path = _write_agent_pipeline(tmp_path, {"script": "prompt.md", **source_fields})

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert "node 'doer'" in message
        assert "'script' is not valid on an 'agent' node" in message
        assert "prompt_file" in message


class TestPromptFileStaysInsideItsBounds:
    """The engine reads the file itself, outside the sandbox, and sends it to a model."""

    @pytest.mark.parametrize("form", ["absolute", "parent", "symlink"])
    def test_a_file_outside_the_workspace_and_pack_is_refused(self, tmp_path, form):
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        outside = tmp_path / "secret.txt"
        outside.write_text("not for a model", encoding="utf-8")
        (workspace / "link.md").symlink_to(outside)
        address = {"absolute": str(outside), "parent": "../secret.txt", "symlink": "link.md"}
        pipeline_path = _write_agent_pipeline(workspace, {"prompt_file": address[form]})

        with pytest.raises(PipelineStartupError, match="resolves outside the workspace"):
            validate_pipeline_startup(workspace, pipeline_path)

    def test_a_directory_is_not_a_prompt_file(self, tmp_path):
        (tmp_path / "prompts").mkdir()
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": "prompts"})

        with pytest.raises(PipelineStartupError, match="does not resolve to a file"):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestPromptFileIsAnAssetOfTheNode:
    """The file takes the place a ``script:`` file has in replay, repair and history."""

    def _config(self, workspace: Path):
        _write_prompt_file(workspace)
        pipeline_path = _write_agent_pipeline(workspace, {"prompt_file": _PROMPT_ADDRESS})
        return validate_pipeline_startup(workspace, pipeline_path)

    def test_editing_the_file_changes_the_definition_hash(self, tmp_path):
        config = self._config(tmp_path)
        stamper = NodeHistoryStamper(config, tmp_path, None, config.id, "run", "run")
        before = stamper.definition_hash(_doer(config))

        _write_prompt_file(tmp_path, "Different instructions.")

        assert stamper.definition_hash(_doer(config)) != before

    def test_a_patched_copy_may_carry_the_prompt_file(self, tmp_path):
        config = self._config(tmp_path)

        assert "p.md" in patchable_file_names(tmp_path, _doer(config))

    def test_a_patched_copy_in_force_replaces_the_prompt_file(self, tmp_path):
        config = self._config(tmp_path)
        patched = tmp_path / "patched" / "p.md"
        patched.parent.mkdir()
        patched.write_text("Patched instructions.", encoding="utf-8")
        copy = PatchedCopy(
            directory=patched.parent,
            replaced_files=("p.md",),
            own_file=patched,
            context=None,
            contract_file=None,
            skill=None,
            contract=None,
        )

        with patched_copy_overlay(copy):
            backend = _execute(config, tmp_path)

        assert backend.invocations[0].node.prompt == "Patched instructions."

    def test_a_prompt_file_named_like_a_bundle_asset_is_not_patched_with_it(self, tmp_path):
        prompts_dir = pack_resolution.authored_pack_root(tmp_path, "mypack") / "prompts"
        prompts_dir.mkdir(parents=True)
        (prompts_dir / "context.md").write_text(_PROMPT_TEXT, encoding="utf-8")
        node = replace(
            _doer(self._config(tmp_path)),
            skill="mypack:brief",
            contract="mypack.brief",
            prompt_file="mypack:prompts/context.md",
        )
        directory = patched_copy_directory(tmp_path, "run-1", node.id)
        directory.mkdir(parents=True)
        (directory / "context.md").write_text("Patched brief.", encoding="utf-8")

        copy = find_patched_copy(tmp_path, "run-1", node)

        assert copy.context == directory / "context.md"
        with patched_copy_overlay(copy):
            assert overlay_own_file_path() is None

    def _replay_hashes(self, workspace: Path, prompt_file: str, patch: ReplayPatch):
        """The two definition hashes of a replay of a node with a bundle and *prompt_file*."""
        config = self._config(workspace)
        node = replace(
            _doer(config), skill="mypack:brief", contract="mypack.brief", prompt_file=prompt_file
        )
        return compute_replay_definition_hashes(
            workspace, workspace / "pipeline.yaml", config, node, patch, workspace / "scratch"
        )

    @pytest.mark.parametrize("linked", [False, True], ids=["file", "link_out_of_the_pack"])
    @pytest.mark.parametrize("workspace_spelling", [False, True], ids=["address", "path"])
    @pytest.mark.parametrize(
        "patch",
        [
            ReplayPatch(prompt="Other instructions."),
            ReplayPatch(assets={"prompts/context.md": "Other instructions."}),
            ReplayPatch(assets={"mypack:prompts/context.md": "Other instructions."}),
        ],
        ids=["prompt", "pack_relative_asset", "addressed_asset"],
    )
    def test_a_replay_refuses_to_patch_a_prompt_file_named_like_a_bundle_asset(
        self, tmp_path, patch, workspace_spelling, linked
    ):
        brief_named_path = _write_prompt_file(tmp_path).with_name("context.md")
        if linked:
            shared_path = tmp_path / "shared" / "brief.md"
            shared_path.parent.mkdir()
            shared_path.write_text(_PROMPT_TEXT, encoding="utf-8")
            brief_named_path.symlink_to(shared_path)
        else:
            brief_named_path.write_text(_PROMPT_TEXT, encoding="utf-8")
        prompt_file = (
            brief_named_path.relative_to(tmp_path).as_posix()
            if workspace_spelling
            else "mypack:prompts/context.md"
        )

        with pytest.raises(ReplayRefused, match="rename the prompt file") as refused:
            self._replay_hashes(tmp_path, prompt_file, patch)

        assert refused.value.reason_code == "patch_not_applicable"
        # The bundle's own brief stays patchable.
        brief_patch = ReplayPatch(assets={"nodes/brief/context.md": "Brief."})
        hash_a, hash_b = self._replay_hashes(tmp_path, prompt_file, brief_patch)
        assert hash_a != hash_b

    @pytest.mark.parametrize(
        "asset_path", ["nodes/brief/context.md", "reference-generated:nodes/brief/context.md"]
    )
    def test_checking_a_replay_patch_generates_no_pack(self, tmp_path, monkeypatch, asset_path):
        def fail_to_generate(*_arguments, **_keywords):
            raise GenerationError("the generator of an unrelated pack failed")

        monkeypatch.setattr(generated_packs, "ensure_generated_pack", fail_to_generate)
        prompt_path = _write_prompt_file(tmp_path).with_name("context.md")
        prompt_path.write_text(_PROMPT_TEXT, encoding="utf-8")
        dependencies = tmp_path / ".artalized" / "dependencies.json"
        dependencies.write_text(json.dumps({"packs": ["reference"]}), encoding="utf-8")
        assert generated_pack_owner(tmp_path, "reference-generated") == "reference"

        hash_a, hash_b = self._replay_hashes(
            tmp_path, "mypack:prompts/context.md", ReplayPatch(assets={asset_path: "Brief."})
        )

        assert hash_a != hash_b

    def test_a_missing_prompt_file_without_a_bundle_is_not_called_a_name_collision(self, tmp_path):
        config = self._config(tmp_path)
        node = replace(_doer(config), prompt_file="mypack:prompts/context.md")

        with pytest.raises(ReplayRefused) as refused:
            compute_replay_definition_hashes(
                tmp_path,
                tmp_path / "pipeline.yaml",
                config,
                node,
                ReplayPatch(prompt="Other instructions."),
                tmp_path / "scratch",
            )

        assert "rename the prompt file" not in str(refused.value)


class TestPromptFileExecution:
    def test_file_contents_reach_the_backend_as_the_prompt(self, tmp_path):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})
        config = validate_pipeline_startup(tmp_path, pipeline_path)

        backend = _execute(config, tmp_path)

        [invocation] = backend.invocations
        assert invocation.node.prompt == _PROMPT_TEXT
        assert invocation.node.prompt_file == _PROMPT_ADDRESS

    def test_file_contents_are_used_verbatim(self, tmp_path):
        templated = "Use ${pipeline.target} as written."
        _write_prompt_file(tmp_path, templated)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})
        config = validate_pipeline_startup(tmp_path, pipeline_path)

        backend = _execute(config, tmp_path)

        assert backend.invocations[0].node.prompt == templated

    def test_the_file_is_read_at_execution_time(self, tmp_path):
        prompt_path = _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        prompt_path.write_text("Edited after startup.", encoding="utf-8")

        backend = _execute(config, tmp_path)

        assert backend.invocations[0].node.prompt == "Edited after startup."

    def test_a_file_removed_after_startup_fails_the_node(self, tmp_path):
        prompt_path = _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        prompt_path.unlink()

        with pytest.raises(NodeExecutionError) as exc_info:
            _execute(config, tmp_path)

        message = str(exc_info.value)
        assert "doer" in message
        assert _PROMPT_ADDRESS in message

    def test_a_file_blanked_after_startup_fails_the_node(self, tmp_path):
        prompt_path = _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt_file": _PROMPT_ADDRESS})
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        prompt_path.write_text(" \n", encoding="utf-8")

        with pytest.raises(NodeExecutionError, match=f"'doer'.*{_PROMPT_ADDRESS}.*empty"):
            _execute(config, tmp_path)

    def test_inline_prompt_is_unchanged(self, tmp_path):
        pipeline_path = _write_agent_pipeline(tmp_path, {"prompt": _PROMPT_TEXT})
        config = validate_pipeline_startup(tmp_path, pipeline_path)

        backend = _execute(config, tmp_path)

        assert backend.invocations[0].node is _doer(config)
        assert backend.invocations[0].node.prompt == _PROMPT_TEXT


class TestAdditionalContextInEveryPromptSource:
    @pytest.mark.parametrize(
        "source_fields",
        [
            {"contract": "some.contract"},
            {"prompt": _PROMPT_TEXT},
            {"prompt_file": _PROMPT_ADDRESS},
        ],
        ids=["contract", "prompt", "prompt_file"],
    )
    def test_additional_context_reaches_agent_in_every_prompt_source(self, tmp_path, source_fields):
        _write_prompt_file(tmp_path)
        pipeline_path = _write_agent_pipeline(
            tmp_path, {**source_fields, "additional_context": "Reply in Dutch."}
        )
        config = load_pipeline_config(pipeline_path)

        backend = _execute(config, tmp_path)

        assert backend.invocations[0].node.additional_context == "Reply in Dutch."


class TestRemovedLogicType:
    def test_logic_node_fails_naming_the_node_and_the_replacement(self, tmp_path):
        pipeline_path = write_yaml(
            tmp_path,
            minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "router": {"type": "logic", "contract": "route", "additional_context": "x"},
                }
            ),
        )

        for load in (
            lambda: load_pipeline_config(pipeline_path),
            lambda: validate_pipeline_startup(tmp_path, pipeline_path),
        ):
            with pytest.raises(PipelineStartupError) as exc_info:
                load()
            message = str(exc_info.value)
            assert "node 'router'" in message
            assert "'logic' was removed" in message
            assert "agent_router" in message
            assert "unknown type" not in message


class TestAiOnlyFieldRefusalsNameCurrentTypes:
    @pytest.mark.parametrize(
        "field",
        [
            {"cache_ttl": "5m"},
            {"tools": ["Read"]},
            {"mcp_servers": ["example"]},
            {"context": "fork"},
        ],
        ids=lambda field: next(iter(field)),
    )
    def test_field_on_a_script_node_names_agent_router_not_logic(self, tmp_path, field):
        pipeline_path = write_yaml(
            tmp_path,
            minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "step": {"type": "script", "script": "run.sh", **field},
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        assert "(agent, agent_router)" in str(exc_info.value)


class TestAgentRouterOutputChannelsRefused:
    @pytest.mark.parametrize("outputs", [{"verdict": {"type": "string"}}, {"output": "stdout"}])
    def test_outputs_block_on_agent_router_fails_naming_the_node(self, tmp_path, outputs):
        pipeline_path = write_yaml(
            tmp_path,
            minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "router": {
                        "type": "agent_router",
                        "contract": "route",
                        "additional_context": "x",
                        "outputs": outputs,
                    },
                    "approved": {
                        "type": "script",
                        "script": "true",
                        "input": {"routed": "${nodes.router.approved}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError, match="node 'router': 'outputs' is not valid"):
            load_pipeline_config(pipeline_path)


class TestRemovedScriptWithContextType:
    def test_script_with_context_node_fails_with_migration_message(self, tmp_path):
        pipeline_path = write_yaml(
            tmp_path,
            minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "contextual": {"type": "script_with_context", "script": "prompt.txt"},
                }
            ),
        )

        for load in (
            lambda: load_pipeline_config(pipeline_path),
            lambda: validate_pipeline_startup(tmp_path, pipeline_path),
        ):
            with pytest.raises(PipelineStartupError) as exc_info:
                load()
            message = str(exc_info.value)
            assert "node 'contextual'" in message
            assert "'script_with_context' was removed" in message
            assert "'agent' node" in message
            assert "prompt_file" in message
            assert "unknown type" not in message

    def test_a_routing_block_error_names_both_replacement_forms(self, tmp_path):
        pipeline_path = write_yaml(
            tmp_path,
            minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "contextual": {
                        "type": "script_with_context",
                        "script": "prompt.txt",
                        "outputs": {"mode": "stdout", "map": {"ok": "OK"}, "default": "no"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            load_pipeline_config(pipeline_path)

        message = str(exc_info.value)
        assert "node 'contextual'" in message
        assert "typed output on the agent node" in message
        assert "deterministic edge condition" in message
        assert "nodes.contextual.<key> == '<literal>'" in message
        assert "'agent_router' node" in message


class TestTypedOutputReplacesRoutingOnTheMockBinding:
    """REQ-PIPELINE-074 AC-008: the documented replacement of an ``outputs:`` routing block."""

    @pytest.mark.parametrize(
        "verdict, taken, skipped",
        [("approve", "on_approve", "on_reject"), ("reject", "on_reject", "on_approve")],
    )
    def test_only_the_matching_downstream_branch_runs(self, tmp_path, verdict, taken, skipped):
        # The node's scratch directory is keyed by the pipeline id, so it is unique per case.
        pipeline_id = f"typed-routing-{uuid.uuid4().hex}"
        write_model_mapping(tmp_path)
        contracts = tmp_path / ".artalized" / "contracts"
        contracts.mkdir(parents=True, exist_ok=True)
        (contracts / "triage.json").write_text(
            json.dumps(
                {
                    "name": "triage",
                    "input": "text",
                    "output": {"verdict": {"type": "enum", "values": ["approve", "reject"]}},
                }
            )
        )
        mock_workflows = tmp_path / ".artalized" / "mock-workflows"
        mock_workflows.mkdir(parents=True, exist_ok=True)
        write_verdict = {"tool": "write_output", "args": {"outputs": {"verdict": verdict}}}
        (mock_workflows / "triage.yaml").write_text(
            yaml.dump({"name": "triage", "branches": [{"default": True, "steps": [write_verdict]}]})
        )
        write_binding(
            tmp_path,
            pipeline_id,
            "mock",
            resolve={"triage": "mock:triage"},
            ai_tool="artalized-mock-agent",
        )
        _write_prompt_file(tmp_path)

        def branch(literal: str) -> dict:
            return {
                "type": "script",
                "script": f"touch ran-{literal}",
                "input": {
                    "verdict": {
                        "from": "${nodes.triage.verdict}",
                        "when": f"nodes.triage.verdict == '{literal}'",
                    }
                },
            }

        pipeline_path = write_yaml(
            tmp_path,
            minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "triage": {
                        "type": "agent",
                        "contract": "triage",
                        "prompt_file": _PROMPT_ADDRESS,
                        "input": {"text": "${nodes.begin.output}"},
                    },
                    "on_approve": branch("approve"),
                    "on_reject": branch("reject"),
                },
                id=pipeline_id,
            ),
        )
        store = make_store(tmp_path)
        register(store, pipeline_id, str(tmp_path))
        # One database for engine state and for the agent's write_output tool, as in production.
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            binding_profile="mock",
            hitl_db_path=tmp_path / "state.db",
        )

        assert (tmp_path / f"ran-{taken.removeprefix('on_')}").exists()
        assert not (tmp_path / f"ran-{skipped.removeprefix('on_')}").exists()
