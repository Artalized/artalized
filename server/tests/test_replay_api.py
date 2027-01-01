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

"""REQ-PIPELINE-108: the node replay verbs, the replay run and the stored comparison.

The replay worker is replaced by a recorder (the worker has its own tests in
`pipeline/tests/test_replay_executor.py`); everything the server does before and
after spawning it runs for real: validation, preflight, hash computation, run and
comparison creation, run summaries and the history filters.
"""

# ruff: noqa: F811

import hashlib
import json
import sqlite3
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.history_blobs import blob_root_for, load
from artalized_pipeline.replay_snapshot import record_snapshot
from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from artalized_server.runner import PipelineRunner
from tests.test_addon_api import _build_api as _build_addon_api
from tests.test_addon_api import (
    _connect_as_addon,
    _grant,
    _register_addon,
)
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
    _send_recv,
    api,
    deployer,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)

PIPELINE_NAME = "rp"
SCRIPT_IDENTITY = "pack:rp/prep"
AGENT_IDENTITY = "pack:rp/report"
SOURCE_TABLES = (
    "node_runs",
    "node_run_usage",
    "node_run_transcripts",
    "node_run_replay_snapshots",
    "run_variables",
)


class _World:
    """A registered project whose pipeline has one script node and one agent node, recorded once."""

    def __init__(self, tmp_path: Path, project_registry, registry, run_monitor) -> None:
        self.workspace = tmp_path / "ws"
        self.workspace.mkdir()
        self._write_definition()
        self.project = project_registry.register("replay-project", str(self.workspace))
        self.record = registry.register(str(self.workspace), f"{PIPELINE_NAME}.yaml")
        self.run_monitor = run_monitor
        self.db_path = run_monitor._db_path
        branch = run_monitor.get_or_create_branch(self.record.id, "main")
        run = run_monitor.create_run(
            pipeline_id=self.record.id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap",
        )
        self.source_run_id = run["id"]
        run_monitor.transition_run(self.source_run_id, "completed")

    def _write_definition(self) -> None:
        artalized = self.workspace / ".artalized"
        (artalized / "bindings").mkdir(parents=True)
        (artalized / "llm_model_mapping.json").write_text(json.dumps({"haiku": "claude-x"}))
        (artalized / "bindings" / f"{PIPELINE_NAME}.default.binding.yaml").write_text(
            yaml.dump(
                {
                    "binding": {
                        "pipeline": PIPELINE_NAME,
                        "profile": "default",
                        "ai_tool": "claude",
                        "resolve": {},
                    }
                }
            )
        )
        definition = {
            "pipeline": {
                "id": PIPELINE_NAME,
                "agent_environment": "ambient",
                "agent_environment_reason": "test",
                "nodes": {
                    "prep": {"type": "script", "script": "printf ok", "side_effects": "none"},
                    "report": {
                        "type": "agent",
                        "prompt": "Summarise.",
                        "model": "haiku",
                        "side_effects": "none",
                    },
                },
            }
        }
        (self.workspace / f"{PIPELINE_NAME}.yaml").write_text(yaml.dump(definition))

    def record_execution(
        self, node_run_id: str, node_id: str, identity: str, *, snapshot: bool = True
    ) -> str:
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, end_timestamp, "
            "node_identity, definition_hash, variable_scope) "
            "VALUES (?, ?, ?, 'completed', '2026-01-01T00:00:00Z', '2026-01-01T00:00:02Z', ?, "
            "'recorded-hash', ?)",
            (node_run_id, self.source_run_id, node_id, identity, self.source_run_id),
        )
        if snapshot:
            record_snapshot(
                conn,
                blob_root_for(self.db_path),
                None,
                node_run_id,
                {
                    "rendered_prompt": "recorded prompt",
                    "session_transcript": None,
                    "workspace_diff": None,
                },
            )
        conn.commit()
        conn.close()
        return node_run_id

    def prune_snapshot(self, node_run_id: str) -> None:
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            "UPDATE node_run_replay_snapshots SET pruned = 1, rendered_prompt = NULL "
            "WHERE node_run_id = ?",
            (node_run_id,),
        )
        conn.commit()
        conn.close()

    def count(self, table: str) -> int:
        conn = sqlite3.connect(self.db_path)
        try:
            return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        finally:
            conn.close()

    def source_dump(self) -> str:
        """The recorded rows of the source run as sorted SQL text, for a byte-identity check."""
        conn = sqlite3.connect(self.db_path)
        try:
            existing = {
                row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            lines: list[str] = []
            for table in SOURCE_TABLES:
                if table in existing:
                    rows = conn.execute(f"SELECT * FROM {table}").fetchall()
                    lines.extend(sorted(f"{table}: {row!r}" for row in rows))
            return "\n".join(lines)
        finally:
            conn.close()

    def tree_digest(self) -> dict[str, tuple[str, int]]:
        """`{relative path: (sha256, mtime_ns)}` of every file under the workspace's `.artalized`."""
        root = self.workspace / ".artalized"
        return {
            str(path.relative_to(root)): (
                hashlib.sha256(path.read_bytes()).hexdigest(),
                path.stat().st_mtime_ns,
            )
            for path in sorted(root.rglob("*"))
            if path.is_file()
        }


@pytest.fixture
def world(tmp_path, project_registry, registry, run_monitor) -> _World:
    return _World(tmp_path, project_registry, registry, run_monitor)


@pytest.fixture
def spawned(api) -> list[tuple[str, str, list[str]]]:
    """Replace the runner's replay spawn with a recorder of `(pipeline_id, run_id, argv)`."""
    calls: list[tuple[str, str, list[str]]] = []

    async def _record(pipeline_id: str, run_id: str, replay_command: list[str]) -> None:
        calls.append((pipeline_id, run_id, replay_command))

    api._runner.run_replay = _record  # type: ignore[method-assign]
    return calls


async def _replay(api, world: _World, node_run_id: str, **fields) -> dict:
    async with await _connect(api) as ws:
        return await _send_recv(
            ws,
            {
                "type": "node_history.replay",
                "project_id": world.project.id,
                "node_run_id": node_run_id,
                **fields,
            },
        )


async def test_a_launch_creates_an_isolated_replay_run_with_replay_of(api, world, spawned):
    source = world.record_execution("nr-script", "prep", SCRIPT_IDENTITY)
    before = world.source_dump()

    reply = await _replay(api, world, source)

    assert reply["type"] == "node_history_replay", reply
    assert reply["definition_hash_a"] == reply["definition_hash_b"]
    assert reply["dispatch_class"] == "single"
    replay_run = world.run_monitor.get_run_raw(reply["replay_run_id"])
    assert replay_run["trigger_source"] == "replay"
    assert replay_run["replay_of"]["node_run_id"] == source
    assert replay_run["replay_comparison_id"] == reply["comparison_id"]
    assert replay_run["status"] == "running"
    detail = world.run_monitor.get_run_with_node_runs(reply["replay_run_id"], world.project.id)
    assert detail["replay_of"] == {
        "node_run_id": source,
        "node_identity": SCRIPT_IDENTITY,
        "run_id": world.source_run_id,
    }
    assert detail["replay_comparison_id"] == reply["comparison_id"]
    assert world.source_dump() == before
    (pipeline_id, run_id, argv) = spawned[0]
    assert (pipeline_id, run_id) == (world.record.id, reply["replay_run_id"])
    assert argv[argv.index("--source-node-run-id") + 1] == source
    assert argv[argv.index("--replay-run-id") + 1] == run_id
    assert argv[argv.index("--definition-hash-b") + 1] == reply["definition_hash_b"]


async def test_the_runs_list_and_run_states_carry_replay_of_only_for_a_replay(api, world, spawned):
    source = world.record_execution("nr-script", "prep", SCRIPT_IDENTITY)
    reply = await _replay(api, world, source)

    runs, _ = world.run_monitor.list_runs(world.record.id, world.project.id)
    by_id = {run["id"]: run for run in runs}
    assert by_id[reply["replay_run_id"]]["replay_of"]["node_run_id"] == source
    assert "replay_of" not in by_id[world.source_run_id]
    state = world.run_monitor.get_run_state(reply["replay_run_id"])
    assert state["replay_of"]["run_id"] == world.source_run_id
    assert state["replay_comparison_id"] == reply["comparison_id"]
    pipeline_states = {
        entry["id"]: entry for entry in world.run_monitor.list_pipeline_run_states(world.record.id)
    }
    assert "replay_of" in pipeline_states[reply["replay_run_id"]]
    assert "replay_of" not in pipeline_states[world.source_run_id]


async def test_samples_default_to_three_for_a_sampled_node(api, world, spawned):
    source = world.record_execution("nr-agent", "report", AGENT_IDENTITY)

    reply = await _replay(api, world, source)

    assert reply["dispatch_class"] == "sampled"
    assert reply["samples_per_side"] == 3
    argv = spawned[0][2]
    assert argv[argv.index("--samples") + 1] == "3"


async def test_samples_above_the_maximum_are_rejected_not_clamped_and_create_no_run(
    api, world, spawned
):
    source = world.record_execution("nr-agent", "report", AGENT_IDENTITY)
    runs_before = world.count("runs")

    over = await _replay(api, world, source, samples=21)
    zero = await _replay(api, world, source, samples=0)
    text = await _replay(api, world, source, samples="3")
    at_maximum = await _replay(api, world, source, samples=20)

    for rejected in (over, zero, text):
        assert rejected["type"] == "error"
        assert rejected["code"] == "invalid_input"
        assert rejected["field"] == "samples"
    assert "20" in over["message"]
    assert at_maximum["type"] == "node_history_replay"
    assert at_maximum["samples_per_side"] == 20
    assert world.count("runs") == runs_before + 1
    assert world.count("node_replay_comparisons") == 1
    assert len(spawned) == 1


async def test_a_pruned_snapshot_and_a_pre_capture_execution_are_refused_without_a_run(
    api, world, spawned
):
    pruned = world.record_execution("nr-pruned", "prep", SCRIPT_IDENTITY)
    world.prune_snapshot(pruned)
    pre_capture = world.record_execution("nr-old", "prep", SCRIPT_IDENTITY, snapshot=False)
    runs_before = world.count("runs")

    pruned_reply = await _replay(api, world, pruned)
    old_reply = await _replay(api, world, pre_capture)

    assert (pruned_reply["type"], pruned_reply["code"]) == ("error", "snapshot_pruned")
    assert (old_reply["type"], old_reply["code"]) == ("error", "no_replay_snapshot")
    assert "pruned" in pruned_reply["message"]
    assert "predates" in old_reply["message"]
    assert world.count("runs") == runs_before
    assert world.count("node_replay_comparisons") == 0
    assert spawned == []


async def test_an_execution_outside_the_project_and_a_missing_field_are_rejected(
    api, world, spawned
):
    world.record_execution("nr-script", "prep", SCRIPT_IDENTITY)

    unknown = await _replay(api, world, "nr-unknown")
    async with await _connect(api) as ws:
        missing = await _send_recv(
            ws, {"type": "node_history.replay", "project_id": world.project.id}
        )

    assert unknown["code"] == "not_found"
    assert missing["field"] == "node_run_id"
    assert spawned == []


async def test_a_patch_gets_its_own_hash_and_never_writes_the_installed_definition(
    api, world, spawned
):
    source = world.record_execution("nr-agent", "report", AGENT_IDENTITY)
    installed_before = world.tree_digest()
    definition_before = (world.workspace / f"{PIPELINE_NAME}.yaml").read_bytes()

    reply = await _replay(api, world, source, samples=2, patch={"prompt": "Summarise briefly."})

    assert reply["type"] == "node_history_replay"
    assert reply["definition_hash_a"] != reply["definition_hash_b"]
    assert world.tree_digest() == installed_before
    assert (world.workspace / f"{PIPELINE_NAME}.yaml").read_bytes() == definition_before
    comparison = world.run_monitor.get_replay_comparison(world.project.id, reply["comparison_id"])
    assert json.loads(load(blob_root_for(world.db_path), comparison["patch_blob"])) == {
        "prompt": "Summarise briefly."
    }
    argv = spawned[0][2]
    assert argv[argv.index("--patch-blob") + 1] == comparison["patch_blob"]


async def test_a_patch_the_node_cannot_take_is_refused_without_a_run(api, world, spawned):
    source = world.record_execution("nr-script", "prep", SCRIPT_IDENTITY)
    runs_before = world.count("runs")

    reply = await _replay(api, world, source, patch={"prompt": "x"})

    assert (reply["type"], reply["code"]) == ("error", "patch_not_applicable")
    assert world.count("runs") == runs_before
    assert spawned == []


async def test_the_comparison_verb_returns_both_hashes_samples_and_the_source(api, world, spawned):
    source = world.record_execution("nr-agent", "report", AGENT_IDENTITY)
    reply = await _replay(api, world, source, patch={"prompt": "Summarise briefly."})

    async with await _connect(api) as ws:
        comparison = await _send_recv(
            ws,
            {
                "type": "node_history.replay_comparison.get",
                "project_id": world.project.id,
                "comparison_id": reply["comparison_id"],
            },
        )
        missing = await _send_recv(
            ws,
            {
                "type": "node_history.replay_comparison.get",
                "project_id": world.project.id,
                "comparison_id": "unknown",
            },
        )
        other_project = await _send_recv(
            ws,
            {
                "type": "node_history.replay_comparison.get",
                "project_id": "another-project",
                "comparison_id": reply["comparison_id"],
            },
        )

    assert comparison["type"] == "node_history_replay_comparison"
    assert comparison["definition_hash_a"] == reply["definition_hash_a"]
    assert comparison["definition_hash_b"] == reply["definition_hash_b"]
    assert comparison["status"] == "pending"
    assert comparison["samples"] == []
    assert comparison["source_execution"]["node_run_id"] == source
    assert missing["code"] == "not_found"
    assert other_project["code"] == "not_found"


async def test_comparisons_list_by_identity_and_hash_pair(api, world, spawned):
    source = world.record_execution("nr-agent", "report", AGENT_IDENTITY)
    patched = await _replay(api, world, source, patch={"prompt": "Summarise briefly."})
    original = await _replay(api, world, source)

    async def listing(**fields) -> list[str]:
        async with await _connect(api) as ws:
            frame = await _send_recv(
                ws,
                {
                    "type": "node_history.replay_comparisons.list",
                    "project_id": world.project.id,
                    "identity": AGENT_IDENTITY,
                    **fields,
                },
            )
        assert frame["type"] == "node_history_replay_comparisons"
        return [comparison["id"] for comparison in frame["comparisons"]]

    assert set(await listing()) == {patched["comparison_id"], original["comparison_id"]}
    assert await listing(hash_b=patched["definition_hash_b"]) == [patched["comparison_id"]]
    assert await listing(hash_a="no-such-hash") == []


async def test_node_history_compare_lists_the_stored_replay_comparison(api, world, spawned):
    source = world.record_execution("nr-agent", "report", AGENT_IDENTITY)
    reply = await _replay(api, world, source, patch={"prompt": "Summarise briefly."})
    hash_a, hash_b = reply["definition_hash_a"], reply["definition_hash_b"]

    async def compare(first: str, second: str) -> dict:
        async with await _connect(api) as ws:
            return await _send_recv(
                ws,
                {
                    "type": "node_history.compare",
                    "project_id": world.project.id,
                    "identity": AGENT_IDENTITY,
                    "hash_a": first,
                    "hash_b": second,
                    "min_sample": 1,
                },
            )

    forward = await compare(hash_a, hash_b)
    backward = await compare(hash_b, hash_a)
    unrelated = await compare(hash_a, "unrelated")

    assert [c["id"] for c in forward["replay_comparisons"]] == [reply["comparison_id"]]
    assert [c["id"] for c in backward["replay_comparisons"]] == [reply["comparison_id"]]
    assert unrelated["replay_comparisons"] == []


async def test_default_history_excludes_replay_executions_and_include_replays_shows_them(
    api, world, spawned
):
    source = world.record_execution("nr-script", "prep", SCRIPT_IDENTITY)
    reply = await _replay(api, world, source)
    conn = sqlite3.connect(world.db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, end_timestamp, "
        "node_identity, definition_hash, variable_scope) "
        "VALUES ('nr-sample', ?, 'prep', 'completed', '2026-01-02T00:00:00Z', "
        "'2026-01-02T00:00:01Z', ?, 'recorded-hash', ?)",
        (reply["replay_run_id"], SCRIPT_IDENTITY, reply["replay_run_id"]),
    )
    conn.commit()
    conn.close()

    async def listed(**filters) -> set[str]:
        async with await _connect(api) as ws:
            frame = await _send_recv(
                ws,
                {
                    "type": "node_history.list",
                    "project_id": world.project.id,
                    "identity": SCRIPT_IDENTITY,
                    "filters": filters,
                },
            )
        return {execution["node_run_id"] for execution in frame["executions"]}

    assert await listed() == {source}
    assert await listed(include_replays=True) == {source, "nr-sample"}


async def test_an_addon_without_the_trigger_capability_cannot_launch(tmp_path):
    addon_api = await _build_addon_api(tmp_path)
    try:
        _register_addon(addon_api)
        _grant(addon_api, Capability.READ, GLOBAL_SCOPE)
        ws, _ = await _connect_as_addon(addon_api)
        try:
            denied = await _send_recv(
                ws,
                {"type": "node_history.replay", "project_id": "p", "node_run_id": "nr"},
            )
            allowed = await _send_recv(
                ws,
                {
                    "type": "node_history.replay_comparisons.list",
                    "project_id": "p",
                    "identity": "pack:rp/prep",
                },
            )
        finally:
            await ws.close()
    finally:
        await addon_api.stop()

    assert denied["code"] == "not_authorized"
    assert denied["capability"] == "trigger"
    assert allowed["type"] == "node_history_replay_comparisons"


class TestRunnerReplaySpawn:
    """`PipelineRunner.run_replay` drives the worker through the pipeline_fn and ends the run row."""

    @staticmethod
    def _runner_and_run(world: _World, registry, pipeline_fn):
        runner = PipelineRunner(
            registry, pipeline_fn=pipeline_fn, run_writer=world.run_monitor, subprocess_mode=True
        )
        run_id = world.run_monitor.activate_for_replay(
            pipeline_id=world.record.id, replay_of_node_run_id="nr-script"
        )
        return runner, run_id

    async def test_a_worker_that_exits_cleanly_completes_the_replay_run(self, world, registry):
        seen: list[dict] = []
        runner, run_id = self._runner_and_run(
            world, registry, lambda *args, **kwargs: seen.append(kwargs)
        )

        await runner.run_replay(world.record.id, run_id, ["python", "-m", "x", "replay"])

        assert world.run_monitor.get_run_raw(run_id)["status"] == "completed"
        assert seen[0]["replay_command"] == ["python", "-m", "x", "replay"]
        assert seen[0]["run_id"] == run_id
        assert "process_registry" in seen[0]

    async def test_a_worker_failure_fails_the_run_once_without_a_retry(self, world, registry):
        calls: list[str] = []

        def failing(*args, **kwargs):
            calls.append(kwargs["run_id"])
            raise RuntimeError('replay_refused: {"reason_code": "snapshot_pruned"}')

        runner, run_id = self._runner_and_run(world, registry, failing)

        await runner.run_replay(world.record.id, run_id, ["python", "-m", "x", "replay"])

        run = world.run_monitor.get_run_raw(run_id)
        assert run["status"] == "failed"
        assert "snapshot_pruned" in run["failure_reason"]
        assert calls == [run_id]
        assert world.count("runs") == 2

    async def test_a_cancelled_run_keeps_its_terminal_status(self, world, registry):
        def cancelled(*args, **kwargs):
            world.run_monitor.transition_run(kwargs["run_id"], "cancelled")
            raise RuntimeError("terminated")

        runner, run_id = self._runner_and_run(world, registry, cancelled)

        await runner.run_replay(world.record.id, run_id, ["python", "-m", "x", "replay"])

        assert world.run_monitor.get_run_raw(run_id)["status"] == "cancelled"
