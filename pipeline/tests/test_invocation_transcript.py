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

"""REQ-PIPELINE-111 AC-004: a redacted transcript is kept per agent invocation.

The transcript comes from the invocation's own stream (argv, stream-json
stdout, stderr), so it exists for every binding and outlives the scratch
directory the node ran in.
"""

import json

import pytest

from artalized_pipeline.history_blobs import blob_digest_of, blob_path, blob_root_for
from artalized_pipeline.invocation_evidence import InvocationEvidence
from artalized_pipeline.invocation_transcript import REDACTION, redact, transcript_record
from artalized_pipeline.runner import run_scratch_root
from tests._agent_run_harness import TOOL_NAME, run_agent_pipeline
from tests._helpers import register_cli_double

_SECRET = "s3cr3t-value-123"
_RESULT_EVENT = {
    "type": "result",
    "subtype": "success",
    "is_error": False,
    "result": "done",
    "session_id": "sess-transcript",
    "model": "claude-haiku-5-5",
    "total_cost_usd": 0.001,
    "usage": {"input_tokens": 3, "output_tokens": 4},
}
_ASSISTANT_EVENT = {
    "type": "assistant",
    "message": {
        "id": "m1",
        "model": "claude-haiku-5-5",
        "usage": {"input_tokens": 3, "output_tokens": 4},
        "content": [{"type": "text", "text": "working"}],
    },
    "session_id": "sess-transcript",
}
_NODES = {
    "report": {
        "type": "agent",
        "prompt": "Summarise.",
        "interpolate_inputs": True,
        "input": {"api_token": _SECRET, "topic": "weather"},
    }
}


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double(TOOL_NAME):
        yield


def _stream_double(result_text: str = "done", exit_code: int = 0, stderr: str = "") -> str:
    result = {**_RESULT_EVENT, "result": result_text}
    return f"""
import json
import sys

print(json.dumps({_ASSISTANT_EVENT!r}))
print(json.dumps({result!r}))
sys.stderr.write({stderr!r})
sys.exit({exit_code})
"""


def _node_run_id(store, run_id: str) -> str:
    return store.list_invocation_usage(run_id)[0]["node_run_id"]


class TestTranscriptRecord:
    def test_redact_replaces_longest_secret_first(self) -> None:
        text = "token=abc123456 and abc"

        assert redact(text, ["abc", "abc123456"]) == f"token={REDACTION} and {REDACTION}"

    def test_redact_ignores_empty_secrets(self) -> None:
        assert redact("plain text", ["", ""]) == "plain text"

    def test_record_redacts_argv_stdout_and_stderr_and_carries_no_environment(self) -> None:
        evidence = InvocationEvidence(
            command=("claude", "-p", f"use {_SECRET}"),
            node_prompt=f"use {_SECRET}",
            instructions_text=None,
            resumed_session_id=None,
            session_id="sess",
            stdout=f'{{"result": "{_SECRET}"}}',
            stderr=f"boom {_SECRET}",
            isolate=False,
            exec_cwd=None,
            secret_values=(_SECRET,),
        )

        argv, stdout, stderr = transcript_record(evidence)

        assert argv == ["claude", "-p", f"use {REDACTION}"]
        assert _SECRET not in stdout and REDACTION in stdout
        assert stderr == f"boom {REDACTION}"


class TestEngineStoresTranscript:
    def test_transcript_holds_argv_stream_and_stderr(self, tmp_path, monkeypatch) -> None:
        store, run_id = run_agent_pipeline(
            tmp_path, monkeypatch, _NODES, _stream_double(stderr="a warning\n")
        )

        [transcript] = store.list_invocation_transcripts(_node_run_id(store, run_id))

        assert "-p" in transcript["command"]
        assert "--output-format" in transcript["command"]
        events = [json.loads(line) for line in transcript["transcript"].splitlines()]
        assert [event["type"] for event in events] == ["assistant", "result"]
        assert transcript["stderr"] == "a warning\n"
        assert transcript["attempt_number"] == 1

    def test_secret_keyed_input_is_redacted_everywhere_and_environment_is_absent(
        self, tmp_path, monkeypatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_TEST_SECRET_ENV", "leak-me")
        script = _stream_double(result_text=f"echoing {_SECRET}", stderr=f"saw {_SECRET}\n")

        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _NODES, script)

        [transcript] = store.list_invocation_transcripts(_node_run_id(store, run_id))
        stored_text = json.dumps(transcript)
        assert _SECRET not in stored_text
        assert "leak-me" not in stored_text
        prompt = transcript["command"][transcript["command"].index("-p") + 1]
        assert "weather" in prompt
        assert prompt.count(REDACTION) >= 1
        assert REDACTION in transcript["transcript"]
        assert REDACTION in transcript["stderr"]

    def test_transcript_outlives_the_node_scratch_directory(self, tmp_path, monkeypatch) -> None:
        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _NODES, _stream_double())

        scratch = run_scratch_root() / run_id / "report"
        [transcript] = store.list_invocation_transcripts(_node_run_id(store, run_id))

        assert not scratch.exists()
        assert transcript["transcript"]

    def test_large_transcript_is_a_blob_that_still_reads_back(self, tmp_path, monkeypatch) -> None:
        large = "x" * 100_000
        store, run_id = run_agent_pipeline(
            tmp_path, monkeypatch, _NODES, _stream_double(result_text=large)
        )

        node_run_id = _node_run_id(store, run_id)
        [transcript] = store.list_invocation_transcripts(node_run_id)
        raw_row = _raw_transcript_column(store, node_run_id)

        digest = blob_digest_of(raw_row)
        assert digest is not None
        assert blob_path(blob_root_for(tmp_path / "workspace" / "state.db"), digest).exists()
        assert large in transcript["transcript"]

    def test_failed_invocation_keeps_its_stderr(self, tmp_path, monkeypatch) -> None:
        store, run_id = run_agent_pipeline(
            tmp_path,
            monkeypatch,
            _NODES,
            _stream_double(exit_code=1, stderr="tool crashed\n"),
            allow_node_failure=True,
        )

        [transcript] = store.list_invocation_transcripts(_node_run_id(store, run_id))

        assert transcript["stderr"] == "tool crashed\n"
        assert "assistant" in transcript["transcript"]

    def test_plain_text_tool_output_is_the_transcript(self, tmp_path, monkeypatch) -> None:
        script = """
print("just some plain text")
"""

        store, run_id = run_agent_pipeline(tmp_path, monkeypatch, _NODES, script)

        [transcript] = store.list_invocation_transcripts(_node_run_id(store, run_id))
        assert transcript["transcript"].strip() == "just some plain text"


def _raw_transcript_column(store, node_run_id: str) -> str:
    with store._connect() as conn:
        row = conn.execute(
            "SELECT transcript FROM node_run_transcripts WHERE node_run_id = ?", (node_run_id,)
        ).fetchone()
    return row["transcript"]
