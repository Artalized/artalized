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
"""Tests for REQ-PIPELINE-089: prompt-cache lapse detection before shared/fork resumes."""

from __future__ import annotations

import stat
import textwrap
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.cache_lapse import (
    CLOCK_OFFSET_ENV_VAR,
    CacheLapse,
    current_time,
    detect_cache_lapse,
    ttl_seconds,
)
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.models import CacheTtl
from artalized_pipeline.state import SQLiteStateStore
from tests._helpers import register_cli_double

_NOW = datetime(2026, 10, 1, 12, 0, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double("fake-ai-tool"):
        yield


def _completed(seconds_ago: float) -> str:
    return (_NOW - timedelta(seconds=seconds_ago)).isoformat().replace("+00:00", "Z")


class TestTtlSeconds:
    def test_buckets_and_default(self) -> None:
        assert ttl_seconds(CacheTtl.FIVE_MINUTES) == 300
        assert ttl_seconds(CacheTtl.ONE_HOUR) == 3600
        assert ttl_seconds(None) == 300


class TestDetectCacheLapse:
    def test_within_ttl_is_not_a_lapse(self) -> None:
        assert detect_cache_lapse("a", _completed(120), _NOW, CacheTtl.FIVE_MINUTES) is None

    def test_exactly_at_ttl_is_not_a_lapse(self) -> None:
        assert detect_cache_lapse("a", _completed(300), _NOW, None) is None

    def test_over_ttl_is_a_lapse_with_elapsed_and_ttl(self) -> None:
        lapse = detect_cache_lapse("a", _completed(301), _NOW, None)
        assert lapse == CacheLapse("a", 301.0, 300)

    def test_none_ttl_uses_five_minute_default(self) -> None:
        assert detect_cache_lapse("a", _completed(400), _NOW, None) is not None

    def test_one_hour_ttl_tolerates_long_gaps(self) -> None:
        assert detect_cache_lapse("a", _completed(1800), _NOW, CacheTtl.ONE_HOUR) is None
        lapse = detect_cache_lapse("a", _completed(3700), _NOW, CacheTtl.ONE_HOUR)
        assert lapse is not None and lapse.effective_ttl_seconds == 3600

    @pytest.mark.parametrize("completed_at", [None, "", "not-a-timestamp"])
    def test_missing_or_unparseable_timestamp_is_not_a_lapse(self, completed_at) -> None:
        assert detect_cache_lapse("a", completed_at, _NOW, None) is None


class TestClockOffset:
    def test_offset_env_shifts_now(self, monkeypatch) -> None:
        monkeypatch.setenv(CLOCK_OFFSET_ENV_VAR, "1000")
        shifted = current_time()
        assert shifted - datetime.now(timezone.utc) > timedelta(seconds=990)

    def test_invalid_offset_is_ignored(self, monkeypatch) -> None:
        monkeypatch.setenv(CLOCK_OFFSET_ENV_VAR, "soon")
        assert abs(current_time() - datetime.now(timezone.utc)) < timedelta(seconds=5)


def _install_counting_ai_tool(
    bin_dir: Path, invocation_log: Path, session_id: str | None = "sess-abc"
) -> None:
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "fake-ai-tool"
    tool.write_text(
        textwrap.dedent(f"""#!/usr/bin/env python3
import json
import sys

with open({str(invocation_log)!r}, "a") as log:
    log.write("call\\n")
argv = sys.argv[1:]
fmt = argv[argv.index("--output-format") + 1] if "--output-format" in argv else "text"
if fmt in ("json", "stream-json"):
    print(json.dumps({{
        "type": "result", "result": "ok", "session_id": {session_id!r} if {session_id!r} else None,
        "model": "claude-haiku-5-5", "total_cost_usd": 0.01,
        "usage": {{"input_tokens": 1, "output_tokens": 2}},
    }}))
else:
    print("ok")
""")
    )
    tool.chmod(tool.stat().st_mode | stat.S_IEXEC)


def _run_two_node_pipeline(
    tmp_path: Path,
    monkeypatch,
    second_context: str,
    clock_offset: int | None,
    session_id: str | None = "sess-abc",
    ai_tool: str = "fake-ai-tool",
):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / ".artalized").mkdir()
    invocation_log = tmp_path / "invocations.log"
    _install_counting_ai_tool(workspace / "bin", invocation_log, session_id)
    monkeypatch.setenv("PATH", f"{workspace / 'bin'}:/usr/bin:/bin")
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    if clock_offset is None:
        monkeypatch.delenv(CLOCK_OFFSET_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(CLOCK_OFFSET_ENV_VAR, str(clock_offset))

    pipeline_id = "cache-lapse-test"
    second_node = {
        "type": "agent",
        "prompt": "Continue.",
        "input": {"upstream_output": "${nodes.first.output}"},
    }
    if second_context != "fresh":
        second_node["context"] = second_context
    config = {
        "pipeline": {
            "id": pipeline_id,
            "binding_profile": "default",
            "agent_environment": "ambient",
            "agent_environment_reason": "The fake AI tool cannot isolate.",
            "nodes": {"first": {"type": "agent", "prompt": "Start."}, "second": second_node},
        }
    }
    pipeline_path = workspace / f"{pipeline_id}.yaml"
    pipeline_path.write_text(yaml.dump(config))
    bindings_dir = workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    (bindings_dir / f"{pipeline_id}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": pipeline_id,
                    "profile": "default",
                    "ai_tool": ai_tool,
                    "resolve": {},
                }
            }
        )
    )

    db_path = workspace / "state.db"
    state = SQLiteStateStore(db_path)
    state.register_pipeline(pipeline_id, str(workspace.resolve()))
    identity_store = IdentityStore(db_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="cache-lapse-snapshot",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    run_pipeline(
        pipeline_id,
        pipeline_path,
        workspace,
        state,
        run_id=run["id"],
        identity_store=identity_store,
        hitl_db_path=db_path,
    )
    rows_by_node = {row["node_id"]: row for row in identity_store.list_invocation_usage(run["id"])}
    invocation_count = (
        len(invocation_log.read_text().splitlines()) if invocation_log.exists() else 0
    )
    return rows_by_node, invocation_count


def _lapse_columns(row: dict) -> tuple:
    return (
        row["cache_lapse_predecessor"],
        row["cache_lapse_elapsed_seconds"],
        row["cache_lapse_ttl_seconds"],
    )


class TestEngineRecordsLapse:
    def test_shared_node_after_lapse_is_flagged(self, tmp_path, monkeypatch) -> None:
        rows, _ = _run_two_node_pipeline(tmp_path, monkeypatch, "shared", clock_offset=4000)
        predecessor, elapsed, ttl = _lapse_columns(rows["second"])
        assert predecessor == "first"
        assert elapsed > 3900
        assert ttl == 300
        assert _lapse_columns(rows["first"]) == (None, None, None)

    def test_fork_node_after_lapse_names_predecessor(self, tmp_path, monkeypatch) -> None:
        rows, _ = _run_two_node_pipeline(tmp_path, monkeypatch, "fork", clock_offset=4000)
        assert rows["second"]["cache_lapse_predecessor"] == "first"

    def test_shared_node_within_ttl_has_null_columns(self, tmp_path, monkeypatch) -> None:
        rows, _ = _run_two_node_pipeline(tmp_path, monkeypatch, "shared", clock_offset=None)
        assert _lapse_columns(rows["second"]) == (None, None, None)

    def test_isolated_node_is_never_flagged(self, tmp_path, monkeypatch) -> None:
        rows, _ = _run_two_node_pipeline(tmp_path, monkeypatch, "fresh", clock_offset=4000)
        assert _lapse_columns(rows["second"]) == (None, None, None)

    def test_detection_adds_no_model_invocations(self, tmp_path_factory, monkeypatch) -> None:
        _, lapsed_count = _run_two_node_pipeline(
            tmp_path_factory.mktemp("a"), monkeypatch, "shared", clock_offset=4000
        )
        _, normal_count = _run_two_node_pipeline(
            tmp_path_factory.mktemp("b"), monkeypatch, "shared", clock_offset=None
        )
        assert lapsed_count == normal_count == 2

    def test_real_tool_without_predecessor_session_is_not_flagged(
        self, tmp_path, monkeypatch
    ) -> None:
        # No recorded session means nothing is resumed, so no cache re-write is paid.
        rows, _ = _run_two_node_pipeline(
            tmp_path, monkeypatch, "shared", clock_offset=4000, session_id=None
        )
        assert _lapse_columns(rows["second"]) == (None, None, None)

    def test_sessionless_stand_in_tool_is_flagged(self, tmp_path, monkeypatch) -> None:
        # bug-001: stand-in tools never record a session yet simulate the resume.
        rows, _ = _run_two_node_pipeline(
            tmp_path, monkeypatch, "shared", clock_offset=4000, ai_tool="artalized-mock-agent"
        )
        assert rows["second"]["cache_lapse_predecessor"] == "first"
