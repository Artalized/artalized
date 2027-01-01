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

"""REQ-CLI-042: `artalized runs status` and `runs attach` work for a run with a 20 MB record.

The real server and the real client, over a real socket: the size limit lives in the
client's WebSocket connection, so no fake client can show it.
"""

import asyncio
import io
import json
import sqlite3
import time
from pathlib import Path

import pytest

from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _port,
    _seed_run_data,
    api,
    deployer,
    manual_state_poll,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)

pytest.importorskip("artalized_cli")

from artalized_cli import run_attach  # noqa: E402
from artalized_cli.app import build_arg_parser  # noqa: E402
from artalized_cli.client import ServerClient  # noqa: E402
from artalized_cli.commands import EXIT_OK  # noqa: E402
from artalized_cli.commands import runs as runs_command  # noqa: E402
from artalized_cli.config import Config  # noqa: E402

_LONG_RUN = "run-long"
_SHORT_RUN = "run-short"
_RECORD_BYTES = 20_000_000
_NODE_COUNT = 5
_SHORT_OUTPUT = "short output\n"
_LONG_OUTPUT = "0123456789abcde\n" * (_RECORD_BYTES // _NODE_COUNT // 16)


def _seed_run(db_path: Path, pipeline_id: str, run_id: str, number: int, output: str) -> None:
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
            "dag_snapshot_id, status, start_timestamp) "
            "VALUES (?, ?, 'branch-seed-1', ?, 'api', 'snap-seed-1', 'running', "
            "'2026-04-01T00:00:00Z')",
            (run_id, pipeline_id, number),
        )
        for index in range(_NODE_COUNT):
            connection.execute(
                "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, output) "
                "VALUES (?, ?, ?, 'completed', ?, ?)",
                (
                    f"{run_id}-node-{index}",
                    run_id,
                    f"step-{index}",
                    f"2026-04-01T00:00:0{index}Z",
                    output,
                ),
            )


def _complete(db_path: Path, run_id: str) -> None:
    with sqlite3.connect(db_path) as connection:
        connection.execute("UPDATE runs SET status = 'completed' WHERE id = ?", (run_id,))


@pytest.fixture
def workspace(api, manual_state_poll, store, project_registry, registry, run_monitor, tmp_path):
    """A registered project with one long and one short run, both still running."""
    path = tmp_path / "ws-long-run"
    path.mkdir()
    project = project_registry.register("long-run-proj", str(path))
    pipeline = registry.register(str(path), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)
    _seed_run(store._db_path, pipeline.id, _LONG_RUN, 2, _LONG_OUTPUT)
    _seed_run(store._db_path, pipeline.id, _SHORT_RUN, 3, _SHORT_OUTPUT)
    record = json.dumps(run_monitor.get_run_with_node_runs(_LONG_RUN, project.id))
    assert len(record) >= _RECORD_BYTES
    return path


async def _invoke(api, workspace: Path, argv: list[str]) -> tuple[int, str, str]:
    """Run the CLI on its own thread and event loop, as a separate process would."""
    url = f"ws://127.0.0.1:{_port(api)}"
    stdout = io.StringIO()
    stderr = io.StringIO()
    code = await asyncio.to_thread(
        runs_command.run,
        build_arg_parser().parse_args(argv),
        Config(server_url=url),
        client_factory=lambda _config: ServerClient(url=url),
        workspace_root=workspace,
        stdout=stdout,
        stderr=stderr,
        signal_installer=lambda _event: lambda: None,
    )
    return code, stdout.getvalue(), stderr.getvalue()


async def test_long_run_status_prints_what_a_short_run_prints(api, store, workspace):
    printed = {}
    for run_id in (_LONG_RUN, _SHORT_RUN):
        _complete(store._db_path, run_id)
        code, out, err = await _invoke(api, workspace, ["runs", "status", run_id])
        assert (code, err) == (EXIT_OK, "")
        printed[run_id] = out.replace(run_id, "RUN")

    assert "run RUN completed" in printed[_LONG_RUN]
    assert "step-4: completed" in printed[_LONG_RUN]
    assert printed[_LONG_RUN] == printed[_SHORT_RUN]


async def test_long_run_status_json_prints_the_whole_record(api, store, workspace):
    records = {}
    for run_id, output in ((_LONG_RUN, _LONG_OUTPUT), (_SHORT_RUN, _SHORT_OUTPUT)):
        _complete(store._db_path, run_id)
        code, out, err = await _invoke(api, workspace, ["runs", "status", run_id, "--json"])
        assert (code, err) == (EXIT_OK, "")
        record = json.loads(out)
        assert [node_run.pop("output") == output for node_run in record["node_runs"]] == [
            True
        ] * _NODE_COUNT
        del record["run_number"]
        records[run_id] = json.dumps(record, sort_keys=True).replace(run_id, "RUN")

    assert records[_LONG_RUN] == records[_SHORT_RUN]


async def test_long_run_attach_reads_the_record_and_reports_the_end(
    api, store, run_monitor, workspace, monkeypatch
):
    # No event reports the end: the poll is stopped and the run ends only after the client
    # has read the record once, so the outcome can come from no other place than that read.
    monkeypatch.setattr(run_attach, "_RUN_EVENT_TIMEOUT_SECONDS", 0.5)
    reads: list[str] = []
    read_record = run_monitor.get_run_with_node_runs

    def counting_read(run_id: str, *args, **kwargs):
        reads.append(run_id)
        return read_record(run_id, *args, **kwargs)

    monkeypatch.setattr(run_monitor, "get_run_with_node_runs", counting_read)

    printed = {}
    for run_id in (_LONG_RUN, _SHORT_RUN):
        attached = asyncio.create_task(_invoke(api, workspace, ["runs", "attach", run_id]))
        deadline = time.monotonic() + 30
        while run_id not in reads and not attached.done():
            assert time.monotonic() < deadline, "attach never read the run"
            await asyncio.sleep(0.05)
        _complete(store._db_path, run_id)
        code, out, err = await asyncio.wait_for(attached, timeout=60)
        assert (code, err) == (EXIT_OK, "")
        assert run_id in reads
        printed[run_id] = out.replace(run_id, "RUN")

    assert "run RUN completed" in printed[_LONG_RUN]
    assert printed[_LONG_RUN] == printed[_SHORT_RUN]
