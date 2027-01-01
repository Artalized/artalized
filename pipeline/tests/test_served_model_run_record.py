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

"""REQ-PIPELINE-077 AC-003 / REQ-PIPELINE-076 AC-6: the model actually served
to a contract-bound agent node is asserted from the run record's
``served_model`` column, not from the pipeline YAML, the binding, or the
command list the test itself would otherwise construct.

A real (non-``scripted``, non-``artalized-mock-agent``) ai_tool is required
for this: those two resolve agent work in-process and never build the CLI
command at all, so they cannot observe ``--model``. A fake ai_tool script is
put on ``PATH`` (the pattern ``pipeline/tests/test_capability_invoke.py`` and
the ``e2e/test_acme_*_e2e.py`` modules already use); it parses its
own argv and prints back whatever followed ``--model`` (or ``none`` when
absent) as the node's entire output. That output is only the forcing
mechanism -- it is how a served model is made to differ from the declared
one deterministically -- and is not itself the assertion target. The
assertion is against ``node_runs.served_model``, populated by
``runner.py``'s ``_extract_served_model``/usage-accumulation path and
persisted by ``identity.py``'s node-run writer (REQ-PIPELINE-076 task-01/02).
"""

import json
from pathlib import Path

import pytest
import yaml

from tests._helpers import register_cli_double

_CONTRACT_NAME = "svc.run"
_PIPELINE_ID = "served-model-test"

# Echoes whatever followed `--model` in its own argv (or `none` when the
# engine passed no override, i.e. the node declared no `model`), proving the
# assertion is sensitive to the pipeline node's `model:` declaration -- it
# would have failed under the pre-fix behaviour where a bundle-only
# declaration was silently ignored on this exact resolution path.
#
# The engine always appends `--output-format stream-json --verbose` to the
# real ai_tool command (`runner.py`'s command builder), and it is the
# streaming `result` event's own `model` field that `_extract_served_model`
# reads into `node_runs.served_model` -- so the fake tool must emit one
# stream-json `result` line, not a plain-text echo, for the served-model
# column to ever be populated.
_FAKE_AI_TOOL_SCRIPT = (
    "#!/usr/bin/env python3\n"
    "import json\n"
    "import sys\n"
    "argv = sys.argv[1:]\n"
    'if "--model" in argv:\n'
    '    served = argv[argv.index("--model") + 1]\n'
    "else:\n"
    '    served = "none"\n'
    'print(json.dumps({"type": "result", "result": served, "model": served}))\n'
)


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double("fake-ai-tool"):
        yield


def _install_fake_ai_tool(workspace: Path) -> None:
    bin_dir = workspace / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "fake-ai-tool"
    tool.write_text(_FAKE_AI_TOOL_SCRIPT)
    tool.chmod(0o755)


def _write_contract_bundle(workspace: Path) -> None:
    """Write the bare node bundle directory plus its flat contract file.

    ``fake-ai-tool`` is not the mock/scripted ai_tool, so
    ``_validate_node_agent_dir`` runs the real workflow-directory check
    (an empty node directory satisfies it, as
    ``TestValidatePipelineStartup.test_workflow_node_valid_with_directory_only``
    in ``test_engine.py`` already establishes) and the node's declared
    ``contract:`` is loaded from ``.artalized/contracts/<name>.json`` for its
    (here, empty) output schema.
    """
    node_dir = workspace / ".artalized" / "nodes" / _CONTRACT_NAME
    node_dir.mkdir(parents=True, exist_ok=True)
    contracts_dir = workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{_CONTRACT_NAME}.json").write_text(
        json.dumps({"name": _CONTRACT_NAME, "output": {}})
    )


def _write_binding(workspace: Path) -> None:
    bindings_dir = workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    body = {
        "binding": {
            "pipeline": _PIPELINE_ID,
            "profile": "default",
            "ai_tool": "fake-ai-tool",
            "resolve": {_CONTRACT_NAME: _CONTRACT_NAME},
        }
    }
    (bindings_dir / f"{_PIPELINE_ID}.default.binding.yaml").write_text(yaml.dump(body))


def _write_pipeline(workspace: Path) -> Path:
    """Write a pipeline with two independent contract-bound agent nodes.

    ``with_model`` declares a non-default logical model (``haiku`` -- not the
    generator's ``sonnet`` default, so the assertion cannot pass by accident
    on a default); ``no_model`` declares none, proving the negative half in
    the same run.
    """
    config = {
        "pipeline": {
            "id": _PIPELINE_ID,
            "binding_profile": "default",
            "agent_environment": "ambient",
            "agent_environment_reason": "The fake AI tool cannot isolate.",
            "nodes": {
                "with_model": {
                    "type": "agent",
                    "contract": _CONTRACT_NAME,
                    "model": "haiku",
                },
                "no_model": {
                    "type": "agent",
                    "contract": _CONTRACT_NAME,
                },
            },
        }
    }
    path = workspace / f"{_PIPELINE_ID}.yaml"
    path.write_text(yaml.dump(config))
    return path


class TestServedModelRunRecord:
    def test_declared_model_resolves_in_the_run_record_and_absence_records_none(
        self, e2e_harness, monkeypatch
    ) -> None:
        workspace = e2e_harness.workspace_root
        _install_fake_ai_tool(workspace)
        _write_contract_bundle(workspace)
        _write_binding(workspace)
        pipeline_path = _write_pipeline(workspace)

        # `ARTALIZED_SANDBOX=disabled` is the engine's own documented escape
        # hatch (see `e2e/test_acme_finalize_e2e.py`'s own
        # `_prepare_workspace`): it switches the agent extension onto
        # `SandboxPolicy.unconfined_env()`, which forwards `PATH` from `os.environ`
        # (an allowlisted variable), so the PATH-prepended fake tool resolves without
        # reproducing the sandbox's own executable-grant machinery. Safe here
        # because the whole point of this test is to run a fully-controlled
        # scripted CLI double, not untrusted extension code.
        monkeypatch.setenv("PATH", f"{workspace / 'bin'}:/usr/bin:/bin")
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

        result = e2e_harness.run(
            _PIPELINE_ID,
            pipeline_path,
            binding_profile="default",
        )

        runs = {(r.get("short_id") or r["node_id"]): r for r in result.node_runs()}

        # AC-003 / REQ-PIPELINE-076 AC-6: the resolved model ID from
        # `.artalized/llm_model_mapping.json` (not the logical name `haiku`)
        # is what actually reached the tool and is what the run record's
        # `served_model` column holds -- the exact fact an inert bundle
        # declaration would get wrong, now asserted against the run record
        # rather than reconstructed from `node_runs.output`.
        assert runs["with_model"]["served_model"] == "claude-haiku-5-5"
        assert runs["no_model"]["served_model"] == "none"


_MISMATCH_AI_TOOL_SCRIPT = (
    "#!/usr/bin/env python3\n"
    "import json\n"
    'print(json.dumps({"type": "result", "result": "ok", "model": "claude-opus-5-5"}))\n'
)


class TestServedModelMismatchWarning:
    """REQ-PIPELINE-095 AC-002/AC-003: a served model differing from the
    requested id is warned about in the node's output."""

    def test_mismatch_is_persisted_in_node_output_chunks(self, e2e_harness, monkeypatch) -> None:
        workspace = e2e_harness.workspace_root
        _install_fake_ai_tool(workspace)
        (workspace / "bin" / "fake-ai-tool").write_text(_MISMATCH_AI_TOOL_SCRIPT)
        _write_contract_bundle(workspace)
        _write_binding(workspace)
        pipeline_path = _write_pipeline(workspace)
        monkeypatch.setenv("PATH", f"{workspace / 'bin'}:/usr/bin:/bin")
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

        result = e2e_harness.run(_PIPELINE_ID, pipeline_path, binding_profile="default")

        runs = {(r.get("short_id") or r["node_id"]): r for r in result.node_runs()}
        assert runs["with_model"]["served_model"] == "claude-opus-5-5"
        chunk_text = "".join(
            chunk["content"]
            for chunk in result.identity_store.list_output_chunks(runs["with_model"]["id"])
        )
        assert "haiku" in chunk_text
        assert "claude-haiku-5-5" in chunk_text
        assert "claude-opus-5-5" in chunk_text
