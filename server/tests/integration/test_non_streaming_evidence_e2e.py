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

"""End-to-end: a non-streaming binding still records turns and a transcript (REQ-PIPELINE-111).

Starts a real ``artalized_server`` process and drives it with the real ``artalized run``
command. A stub ``claude`` on PATH replays ``pipeline/tests/fixtures/non_streaming_turns.jsonl``
when asked for ``--output-format stream-json``; the binding carries no ``streaming`` key. The
assertions read the server's own ``state.db``:

* AC-001: one ``node_run_turns`` row per assistant turn with its tool name and four token
  counts, a ``node_run_offered_context`` row with a JSON ``prefix_derivation``, and the node's
  output equal to the fixture's result text.
* AC-004: a ``node_run_transcripts`` row exists and the size-cap retention removes it.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_pipeline.drained_process import DrainedProcess

_REPO_ROOT = Path(__file__).resolve().parents[3]
_FIXTURE = _REPO_ROOT / "pipeline" / "tests" / "fixtures" / "non_streaming_turns.jsonl"
_CLI_COMMAND = [
    sys.executable,
    "-c",
    "import sys; from artalized_cli.app import main; sys.exit(main())",
]
_PIPELINE_CONFIG = ".artalized/pipelines/turns.yaml"
_PIPELINE_ID = "turns"
_RESULT_TEXT = "the narration"

_SKIP_REASON: str | None = None
try:
    import artalized_cli  # noqa: F401
except ImportError:  # pragma: no cover - environment without the CLI installed
    _SKIP_REASON = "the artalized CLI is not importable in this environment"

pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")

_PIPELINE_YAML = f"""
pipeline:
  id: {_PIPELINE_ID}
  user_invocable: true
  nodes:
    begin:
      uuid: 7d1a2b3c-0000-0000-0000-000000000001
      type: start
      run_lane: main
    report:
      uuid: 7d1a2b3c-0000-0000-0000-000000000002
      type: agent
      prompt: Narrate something.
      input:
        upstream_output: "${{nodes.begin.output}}"
"""

_BINDING_YAML = f"""
binding:
  pipeline: {_PIPELINE_ID}
  profile: default
  ai_tool: claude
  resolve: {{}}
"""

# Replays the recorded stream for a stream-json request and answers a bare text
# request with the result text only, so a regression that stops asking for
# stream-json produces no turn rows and fails the assertions.
_STUB_CLAUDE = f"""#!{sys.executable}
import sys

argv = sys.argv[1:]
output_format = argv[argv.index("--output-format") + 1] if "--output-format" in argv else "text"
if output_format == "stream-json":
    sys.stdout.write(open({str(_FIXTURE)!r}).read())
else:
    print({_RESULT_TEXT!r})
"""


class _Server:
    def __init__(self, workspace: Path) -> None:
        self.workspace = workspace
        self.db_path = workspace / ".artalized" / "state.db"

    def query(self, sql: str, parameters: tuple = ()) -> list[sqlite3.Row]:
        connection = sqlite3.connect(str(self.db_path))
        connection.row_factory = sqlite3.Row
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    def run_pipeline(self) -> subprocess.CompletedProcess:
        return subprocess.run(
            [*_CLI_COMMAND, "run", _PIPELINE_ID, "--no-retry", "--timeout", "120"],
            cwd=self.workspace,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )


def _seed(workspace: Path) -> None:
    from artalized_server.projects import ProjectRegistry
    from artalized_server.registry import PipelineRegistry
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.store import SQLiteStateStore

    db_path = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        ProjectRegistry(store).register("Turns", str(workspace))
        PipelineRegistry(store).register(str(workspace), _PIPELINE_CONFIG)
    finally:
        store.close()


@pytest.fixture
def server(tmp_path: Path) -> Iterator[_Server]:
    workspace = tmp_path / "workspace"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    (workspace / ".artalized" / "bindings").mkdir(parents=True)
    (workspace / _PIPELINE_CONFIG).write_text(_PIPELINE_YAML, encoding="utf-8")
    (workspace / ".artalized" / "bindings" / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        _BINDING_YAML, encoding="utf-8"
    )
    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    bin_dir = tmp_path / "stub-bin"
    bin_dir.mkdir()
    stub = bin_dir / "claude"
    stub.write_text(_STUB_CLAUDE, encoding="utf-8")
    stub.chmod(0o755)
    _seed(workspace)
    # The stub is fully controlled; the sandbox's executable-grant machinery is not
    # what this test is about.
    environment = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "ARTALIZED_SANDBOX": "disabled",
    }
    proc = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(workspace / ".artalized" / "state.db"),
            "--config-dir",
            str(workspace),
        ],
        cwd=_REPO_ROOT,
        env=environment,
    )
    try:
        proc.wait_for_line("Artalized server running on", timeout=30)
        yield _Server(workspace)
    finally:
        proc.stop()


def _recorded_assistant_usages() -> list[dict]:
    events = [json.loads(line) for line in _FIXTURE.read_text().splitlines() if line.strip()]
    return [event["message"]["usage"] for event in events if event["type"] == "assistant"]


def test_non_streaming_binding_records_turns_offered_context_transcript_and_output(
    server: _Server,
) -> None:
    outcome = server.run_pipeline()

    assert outcome.returncode == 0, outcome.stderr + outcome.stdout
    turns = server.query(
        "SELECT t.tool_name, t.input_tokens, t.output_tokens, t.cache_write_tokens, "
        "t.cache_read_tokens FROM node_run_turns t ORDER BY t.turn_index"
    )
    recorded = _recorded_assistant_usages()
    assert [turn["tool_name"] for turn in turns] == [None, "Read", "Bash"]
    for turn, usage in zip(turns, recorded, strict=True):
        assert turn["input_tokens"] == usage["input_tokens"]
        assert turn["output_tokens"] == usage["output_tokens"]
        assert turn["cache_write_tokens"] == usage["cache_creation_input_tokens"]
        assert turn["cache_read_tokens"] == usage["cache_read_input_tokens"]

    (offered,) = server.query("SELECT prefix_derivation FROM node_run_offered_context")
    assert isinstance(json.loads(offered["prefix_derivation"]), dict)
    (transcript,) = server.query("SELECT command, transcript FROM node_run_transcripts")
    assert "-p" in json.loads(transcript["command"])
    assert _RESULT_TEXT in transcript["transcript"]
    (output,) = server.query(
        "SELECT output FROM node_runs WHERE id = (SELECT node_run_id FROM node_run_transcripts)"
    )
    assert output["output"] == _RESULT_TEXT


def test_size_cap_retention_removes_the_transcript(server: _Server) -> None:
    from artalized_server.history_retention import prune_to_cap

    outcome = server.run_pipeline()
    assert outcome.returncode == 0, outcome.stderr + outcome.stdout
    assert len(server.query("SELECT id FROM node_run_transcripts")) == 1

    prune_to_cap(server.db_path, cap_bytes=1)

    assert server.query("SELECT id FROM node_run_transcripts") == []
