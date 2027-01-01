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

"""REQ-FEATURE-004 AC-006: single-shot nodes beside a Claude Code node, end to end.

One pipeline on the `claude` binding runs a plain agent node, a single-shot agent
node and a single-shot logic node. The Messages API is stubbed at the HTTP seam and
`claude` is a fake executable first on PATH that records its environment. The run
happens twice: with the single-shot credential, each single-shot node is one API
request carrying only its own prompt and the Claude Code node never sees the key;
without it both single-shot nodes run on the fallback and the fallback is recorded.
"""

import json
import sqlite3
import stat
from pathlib import Path

import anthropic
import httpx2 as httpx
import pytest
import yaml

from artalized_pipeline.assistant_backends import messages_api

_PIPELINE_ID = "single-shot-demo"
_KEY = "sk-ant-e2e-secret"
_FAKE_CLAUDE = """#!/bin/sh
# Records the environment and the prompt of every invocation, then answers.
n=$(find "__LOG_DIR__" -name 'env.*' | wc -l)
env > "__LOG_DIR__/env.$n"
printf '%s' "$*" > "__LOG_DIR__/argv.$n"
case "$*" in
  *"EXACTLY ONE"*) answer="approved" ;;
  *) answer="done" ;;
esac
printf '%s\n' "{\"type\": \"result\", \"result\": \"$answer\", \"is_error\": false, \"session_id\": \"s-$n\"}"
"""


def _write_scaffolding(workspace: Path) -> Path:
    artalized = workspace / ".artalized"
    (artalized / "contracts").mkdir(parents=True, exist_ok=True)
    (artalized / "bindings").mkdir(parents=True, exist_ok=True)
    (artalized / "nodes" / "gate").mkdir(parents=True, exist_ok=True)
    (artalized / "contracts" / "gate.json").write_text(json.dumps({"name": "gate", "output": {}}))
    (artalized / "bindings" / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": _PIPELINE_ID,
                    "profile": "default",
                    "ai_tool": "claude",
                    "resolve": {"gate": "gate"},
                }
            }
        )
    )
    nodes = {
        "plain": {"type": "agent", "prompt": "Summarize the source text.", "model": "haiku"},
        "translate": {
            "type": "agent",
            "prompt": "Translate the text to French.",
            "model": "haiku",
            "single_shot": True,
            "input": {"text": "${nodes.plain.output}"},
            "outputs": {"translation": {"type": "string", "required": False}},
        },
        "judge": {
            "type": "agent_router",
            "contract": "gate",
            "model": "haiku",
            "single_shot": True,
            "additional_context": "Is the translation acceptable?",
            "input": {"draft": "${nodes.translate.translation}"},
        },
        "accepted": {
            "type": "script",
            "script": "echo accepted",
            "outputs": {"output": "stdout"},
            "input": {"verdict": "${nodes.judge.approved}"},
        },
        "rejected": {
            "type": "script",
            "script": "echo rejected",
            "outputs": {"output": "stdout"},
            "input": {"verdict": "${nodes.judge.rejected}"},
        },
    }
    path = workspace / f"{_PIPELINE_ID}.yaml"
    path.write_text(
        yaml.dump({"pipeline": {"id": _PIPELINE_ID, "binding_profile": "default", "nodes": nodes}})
    )
    return path


def _install_fake_claude(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    bin_dir = tmp_path / "bin"
    log_dir = tmp_path / "claude-log"
    bin_dir.mkdir()
    log_dir.mkdir()
    executable = bin_dir / "claude"
    executable.write_text(_FAKE_CLAUDE.replace("__LOG_DIR__", str(log_dir)))
    executable.chmod(executable.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{bin_dir}:/usr/bin:/bin")
    return log_dir


def _stub_messages_api(monkeypatch: pytest.MonkeyPatch) -> list[httpx.Request]:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        prompt = json.loads(request.content)["messages"][0]["content"]
        text = "approved" if "EXACTLY ONE" in prompt else '{"translation": "bonjour"}'
        return httpx.Response(
            200,
            json={
                "id": "msg_1",
                "type": "message",
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "content": [{"type": "text", "text": text}],
                "stop_reason": "end_turn",
                "stop_sequence": None,
                "usage": {"input_tokens": 40, "output_tokens": 6},
            },
        )

    monkeypatch.setattr(
        messages_api,
        "build_client",
        lambda api_key: anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        ),
    )
    return requests


def _query(db_path: Path, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    with sqlite3.connect(db_path) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(sql, params).fetchall()


@pytest.fixture
def single_shot_run(e2e_harness, tmp_path, monkeypatch):
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ARTALIZED_MESSAGES_API_KEY", raising=False)
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "fake-subscription-token")
    log_dir = _install_fake_claude(tmp_path, monkeypatch)
    requests = _stub_messages_api(monkeypatch)
    pipeline_path = _write_scaffolding(e2e_harness.workspace_root)

    def run():
        return e2e_harness.run(_PIPELINE_ID, pipeline_path, binding_profile="default")

    return run, requests, log_dir, e2e_harness._db_path


def _served_by(db_path: Path) -> dict[str, str | None]:
    rows = _query(db_path, "SELECT node_id, served_by FROM node_runs")
    return {row["node_id"]: row["served_by"] for row in rows}


def test_with_the_credential_single_shot_nodes_use_the_messages_api(
    single_shot_run, monkeypatch
) -> None:
    run, requests, log_dir, db_path = single_shot_run
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", _KEY)

    result = run()

    statuses = result.node_run_statuses()
    assert statuses["plain"] == statuses["translate"] == statuses["judge"] == "completed"
    assert statuses["accepted"] == "completed"
    assert statuses.get("rejected") != "completed"

    # Two API requests, each carrying only the node's own prompt.
    assert len(requests) == 2
    prompts = [json.loads(request.content)["messages"][0]["content"] for request in requests]
    for prompt in prompts:
        for marker in ("write_output", "read_input", "MCP Input Segment", "BEGIN FIXED"):
            assert marker not in prompt
    assert all(_KEY not in prompt for prompt in prompts)
    assert "Translate the text to French." in prompts[0]
    assert "Is the translation acceptable?" in prompts[1]
    assert "draft: bonjour" in prompts[1]

    # Only the plain node ran Claude Code, and it never saw the single-shot key.
    claude_envs = sorted(log_dir.glob("env.*"))
    assert len(claude_envs) == 1
    assert _KEY not in claude_envs[0].read_text()
    assert "ARTALIZED_MESSAGES_API_KEY" not in claude_envs[0].read_text()

    # Usage is recorded per single-shot node run, and the serving path too.
    usage = _query(
        db_path, "SELECT node_id, usage_input_tokens, usage_output_tokens FROM node_run_usage"
    )
    by_node = {
        row["node_id"]: (row["usage_input_tokens"], row["usage_output_tokens"]) for row in usage
    }
    assert by_node["translate"] == (40, 6)
    assert by_node["judge"] == (40, 6)
    chunks = _query(db_path, "SELECT content FROM node_run_output_chunks")
    assert all(_KEY not in chunk["content"] for chunk in chunks)
    served_by = _served_by(db_path)
    assert served_by["translate"] == "messages_api"
    assert served_by["judge"] == "messages_api"
    assert served_by["plain"] is None
    assert served_by["accepted"] is None


def test_without_the_credential_both_single_shot_nodes_use_the_fallback(single_shot_run) -> None:
    run, requests, log_dir, db_path = single_shot_run

    result = run()

    statuses = result.node_run_statuses()
    assert statuses["plain"] == statuses["translate"] == statuses["judge"] == "completed"
    assert requests == []
    assert len(sorted(log_dir.glob("env.*"))) == 3

    served_by = _served_by(db_path)
    assert served_by["translate"] == "claude_code_fallback"
    assert served_by["judge"] == "claude_code_fallback"
    assert served_by["plain"] is None

    notices = _query(
        db_path,
        "SELECT n.node_id, c.content FROM node_run_output_chunks c "
        "JOIN node_runs n ON n.id = c.node_run_id WHERE c.stream = 'stderr'",
    )
    noticed = {row["node_id"]: row["content"] for row in notices}
    assert "translate" in noticed["translate"]
    assert "judge" in noticed["judge"]
