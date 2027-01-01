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

"""REQ-PIPELINE-076 AC-005 / bug-001: a node on the NON-streaming path records
its usage once at completion, against the real invocation shape.

The pre-existing coverage for this half of AC-005 exercised the parse helper
(``_parse_completed_output_usage``) on a hand-written JSON string, and the
one end-to-end test that reached the real command path
(``test_served_model_run_record.py``) used a CLI double that printed JSON
unconditionally. Both were green while a real non-streaming ``claude``
invocation recorded nothing at all: the engine never asked the tool for JSON,
so the tool returned plain text and every usage column stayed NULL.

The CLI double here closes that gap by behaving like the real tool: it reads
its own ``--output-format`` argument and returns plain text unless the engine
explicitly asked for ``json``. A regression that drops the format flag
therefore produces plain text, no usage, and a failing assertion -- exactly
the demo-run symptom bug-001 reported.
"""

import json
from pathlib import Path

import pytest
import yaml

from tests._helpers import register_cli_double

_CONTRACT_NAME = "svc.report"
_PIPELINE_ID = "non-streaming-usage-test"
_REPORTED_INPUT_TOKENS = 1234
_REPORTED_OUTPUT_TOKENS = 56
_REPORTED_COST_USD = 0.0789
_SERVED_MODEL = "claude-haiku-5-5"
_RESULT_TEXT = "the narration"

# Mimics the real `claude` CLI's output-format contract rather than assuming
# one: `--output-format json` returns a single envelope (whose `result` field
# is the assistant text and whose `usage`/`total_cost_usd`/`model` fields are
# the only place per-node usage is ever reported), and anything else -- the
# CLI's own default included -- returns bare assistant text with no usage
# anywhere in it.
_FAKE_AI_TOOL_SCRIPT = f"""#!/usr/bin/env python3
import json
import sys

argv = sys.argv[1:]
output_format = (
    argv[argv.index("--output-format") + 1] if "--output-format" in argv else "text"
)
if output_format in ("json", "stream-json"):
    print(json.dumps({{
        "type": "result",
        "result": {_RESULT_TEXT!r},
        "session_id": "sess-abc",
        "model": {_SERVED_MODEL!r},
        "total_cost_usd": {_REPORTED_COST_USD},
        "usage": {{
            "input_tokens": {_REPORTED_INPUT_TOKENS},
            "output_tokens": {_REPORTED_OUTPUT_TOKENS},
        }},
    }}))
else:
    print({_RESULT_TEXT!r})
"""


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
    node_dir = workspace / ".artalized" / "nodes" / _CONTRACT_NAME
    node_dir.mkdir(parents=True, exist_ok=True)
    contracts_dir = workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{_CONTRACT_NAME}.json").write_text(
        json.dumps({"name": _CONTRACT_NAME, "output": {}})
    )


def _write_binding(workspace: Path) -> None:
    """Write a binding that does NOT declare ``streaming`` -- the bug-001 shape.

    ``False`` is the built-in default for every binding that stays silent on
    the key, so this is the shape most bindings have and the one under which
    the live demo recorded nothing at all.
    """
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
    config = {
        "pipeline": {
            "id": _PIPELINE_ID,
            "binding_profile": "default",
            "agent_environment": "ambient",
            "agent_environment_reason": "The fake AI tool cannot isolate.",
            "nodes": {
                "report": {
                    "type": "agent",
                    "contract": _CONTRACT_NAME,
                    "additional_context": "Narrate something.",
                },
            },
        }
    }
    path = workspace / f"{_PIPELINE_ID}.yaml"
    path.write_text(yaml.dump(config))
    return path


class TestNonStreamingUsageCapture:
    def test_non_streaming_agent_records_usage_cost_and_served_model(
        self, e2e_harness, monkeypatch
    ) -> None:
        workspace = e2e_harness.workspace_root
        _install_fake_ai_tool(workspace)
        _write_contract_bundle(workspace)
        _write_binding(workspace)
        pipeline_path = _write_pipeline(workspace)

        # Same documented escape hatch `test_served_model_run_record.py` uses:
        # the PATH-prepended CLI double is fully controlled, so the sandbox's
        # executable-grant machinery is not what this test is about.
        monkeypatch.setenv("PATH", f"{workspace / 'bin'}:/usr/bin:/bin")
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

        result = e2e_harness.run(
            _PIPELINE_ID,
            pipeline_path,
            binding_profile="default",
        )

        runs = {(r.get("short_id") or r["node_id"]): r for r in result.node_runs()}
        report = runs["report"]

        # AC-005: recorded once at completion -- the whole point of bug-001.
        # Under the pre-fix engine every one of these is NULL, because the
        # tool was never asked for the only format that carries them.
        assert report["usage_input_tokens"] == _REPORTED_INPUT_TOKENS
        assert report["usage_output_tokens"] == _REPORTED_OUTPUT_TOKENS
        assert report["reported_cost"] == _REPORTED_COST_USD
        assert report["served_model"] == _SERVED_MODEL

        # The JSON envelope is transport, not output: the node's recorded
        # output stays the assistant text a plain-text invocation would have
        # produced, so capturing usage costs the run nothing downstream.
        assert _RESULT_TEXT in (report["output"] or "")
        assert "total_cost_usd" not in (report["output"] or "")
