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
# ruff: noqa: F811
# The `env` fixture is imported by name and taken as a parameter.

"""A generator that refuses reaches the client as a structured error, not a dropped connection."""

import json
from pathlib import Path

import yaml

from artalized_server import pack_resolution
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _connect,
    _register,
    _request,
    env,
)

PLATFORM_PACKS = Path(__file__).resolve().parents[2] / "packs"


async def test_a_refusing_generator_answers_a_structured_error_and_keeps_the_connection(
    env, monkeypatch
):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    workspace = (env.tmp_path / "ws").resolve()
    (workspace / ".artalized" / "reference-generator").mkdir(parents=True)
    # An input without the `pipelines` list makes the reference generator refuse.
    (workspace / ".artalized" / "reference-generator" / "input.json").write_text("{}")
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps({"packs": ["reference"]})
    )
    pipeline = {
        "pipeline": {
            "id": "uses-generated-pack",
            "nodes": {
                "only": {"type": "script", "script": "reference-generated:scripts/missing.sh"}
            },
        }
    }
    (workspace / "pipeline.yaml").write_text(yaml.safe_dump(pipeline))
    project, record = _register(env, workspace)

    async with await _connect(env.api) as ws:
        reply = await _request(
            ws,
            {
                "type": "runs.enter",
                "project_id": project.id,
                "pipeline_id": record.id,
                "dry_run": True,
            },
        )
        follow_up = await _request(ws, {"type": "list_pipelines"})

    assert reply["type"] == "error", reply
    assert reply["code"] == "configuration_error"
    assert "Generated pack 'reference-generated' could not be produced" in reply["message"]
    assert follow_up["type"] != "error"
    assert env.started == []
