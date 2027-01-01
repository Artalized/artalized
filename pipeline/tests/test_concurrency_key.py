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

"""A start node's `concurrency_key` in the engine (REQ-PIPELINE-140).

Every launch goes through `create_test_run`, the engine's run launcher, against a
synthetic pipeline and a temporary run database.
"""

import json
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.run_launcher import RunLaunchError, create_test_run

PIPELINE_ID = "keyed-flow"
_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
_SCHEMA_COPIES = (
    ".artalized/schemas/pipeline.schema.json",
    "pipeline/.artalized/schemas/pipeline.schema.json",
    "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json",
)
_UNSET = object()


def _write_pipeline(
    workspace: Path,
    *,
    key: object = "lifecycle:${pipeline.identifiers}",
    cap: int = 1,
    policy: str = "drop",
    nodes: dict | None = None,
    inputs: dict | None = None,
) -> Path:
    start: dict = {
        "type": "start",
        "run_lane": "main",
        "max_concurrent_runs": cap,
        "on_cap_reached": policy,
    }
    if key is not _UNSET:
        start["concurrency_key"] = key
    pipeline = {
        "pipeline": {
            "id": PIPELINE_ID,
            "inputs": inputs
            or {"identifiers": {"type": "text", "label": "Identifiers", "source": "external"}},
            "nodes": nodes or {"begin": start},
        }
    }
    workspace.mkdir(parents=True, exist_ok=True)
    path = workspace / "pipeline.yaml"
    path.write_text(yaml.safe_dump(pipeline))
    return path


def _launch(path: Path, identifiers: str) -> str:
    return create_test_run(
        path, path.parent, path.parent / "state.db", inputs={"identifiers": identifiers}
    )


def _run(path: Path, run_id: str) -> dict:
    run = IdentityStore(path.parent / "state.db").get_run(run_id)
    assert run is not None
    return run


def _run_count(path: Path) -> int:
    with IdentityStore(path.parent / "state.db")._connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]


def test_keyed_lane_starts_another_key_while_one_is_running(tmp_path):
    path = _write_pipeline(tmp_path / "ws")

    first = _launch(path, "REQ-1")
    second = _launch(path, "REQ-2")

    assert _run(path, first)["status"] == "running"
    assert _run(path, second)["status"] == "running"


def test_keyless_start_node_keeps_the_lane_wide_cap(tmp_path):
    path = _write_pipeline(tmp_path / "ws", key=_UNSET)
    _launch(path, "REQ-1")

    with pytest.raises(RunLaunchError, match="cap reached"):
        _launch(path, "REQ-2")


def test_drop_refusal_of_the_engine_launcher_names_the_key_and_the_holder(tmp_path):
    path = _write_pipeline(tmp_path / "ws")
    holder = _launch(path, "REQ-1")

    with pytest.raises(RunLaunchError) as refused:
        _launch(path, "REQ-1")

    assert "lifecycle:REQ-1" in str(refused.value)
    assert holder in str(refused.value)
    assert _run_count(path) == 1


def test_queue_admits_a_same_key_launch_as_pending(tmp_path):
    path = _write_pipeline(tmp_path / "ws", policy="queue")
    _launch(path, "REQ-1")

    other = _launch(path, "REQ-2")
    queued = _launch(path, "REQ-1")

    assert _run(path, other)["status"] == "running"
    assert _run(path, queued)["status"] == "pending"


def test_cancel_oldest_cancels_only_a_run_of_the_same_key(tmp_path):
    path = _write_pipeline(tmp_path / "ws", policy="cancel_oldest")
    other = _launch(path, "REQ-2")
    first = _launch(path, "REQ-1")

    second = _launch(path, "REQ-1")

    assert _run(path, other)["status"] == "running"
    assert _run(path, first)["status"] == "cancelled"
    assert _run(path, second)["status"] == "running"


@pytest.mark.parametrize(
    "ending",
    [RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.INCOMPLETE],
)
def test_every_terminal_ending_releases_the_key(tmp_path, ending):
    path = _write_pipeline(tmp_path / "ws")
    first = _launch(path, "REQ-1")
    IdentityStore(path.parent / "state.db").transition_run(first, ending)

    second = _launch(path, "REQ-1")

    assert _run(path, second)["status"] == "running"


def test_a_paused_run_still_holds_the_key_and_release_needs_no_step(tmp_path):
    path = _write_pipeline(tmp_path / "ws")
    first = _launch(path, "REQ-1")
    IdentityStore(path.parent / "state.db").transition_run(first, RunStatus.PAUSED)

    with pytest.raises(RunLaunchError, match=first):
        _launch(path, "REQ-1")


def test_atomic_activation_across_threads(tmp_path):
    path = _write_pipeline(tmp_path / "ws")
    _launch(path, "warm-up")

    for round_number in range(5):
        key = f"REQ-{round_number}"
        barrier = threading.Barrier(8)
        admitted: list[str] = []
        refused: list[str] = []

        def launch() -> None:
            barrier.wait()
            try:
                admitted.append(_launch(path, key))
            except RunLaunchError as error:
                refused.append(str(error))

        threads = [threading.Thread(target=launch) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert len(admitted) == 1
        assert len(refused) == 7


_PROCESS_LAUNCH = """
import sys, time
from pathlib import Path
from artalized_pipeline.run_launcher import RunLaunchError, create_test_run

path, go = Path(sys.argv[1]), Path(sys.argv[2])
Path(sys.argv[3]).touch()
while not go.exists():
    time.sleep(0.005)
try:
    create_test_run(path, path.parent, path.parent / "state.db", inputs={"identifiers": "REQ-1"})
    print("admitted")
except RunLaunchError as error:
    print("refused" if "concurrency key" in str(error) else error)
"""


def test_atomic_activation_across_processes(tmp_path):
    path = _write_pipeline(tmp_path / "ws")
    _launch(path, "warm-up")
    go = tmp_path / "go"
    ready = [tmp_path / f"ready-{index}" for index in range(6)]
    processes = [
        # unread-pipe-ok: prints one word, which communicate() reads
        subprocess.Popen(
            [sys.executable, "-c", _PROCESS_LAUNCH, str(path), str(go), str(marker)],
            stdout=subprocess.PIPE,
            text=True,
        )
        for marker in ready
    ]
    deadline = time.monotonic() + 60
    while not all(marker.exists() for marker in ready):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    go.touch()

    outputs = sorted(process.communicate(timeout=60)[0].strip() for process in processes)

    assert outputs == ["admitted"] + ["refused"] * 5


@pytest.mark.parametrize(
    "key",
    [
        5,
        "",
        "   ",
        ["${pipeline.identifiers}"],
        "${config.team}",
        "${nodes.begin.output}",
        "${pipeline.undeclared}",
        "${item.value}",
        "lifecycle:${pipeline.identifiers",
    ],
)
def test_startup_refuses_an_invalid_concurrency_key(tmp_path, key):
    path = _write_pipeline(tmp_path / "ws", key=key)

    with pytest.raises(PipelineStartupError) as refused:
        validate_pipeline_startup(path.parent, path)

    assert "begin" in str(refused.value)
    assert "concurrency_key" in str(refused.value)


@pytest.mark.parametrize(
    "extra_node",
    [
        {"type": "script", "script": "true"},
        {"type": "watch", "run_lane": "files", "condition": {"type": "fs.change", "path": "src"}},
    ],
)
def test_startup_refuses_a_concurrency_key_outside_a_start_node(tmp_path, extra_node):
    node = {**extra_node, "concurrency_key": "${pipeline.identifiers}"}
    start = {"type": "start", "run_lane": "main"}
    path = _write_pipeline(tmp_path / "ws", nodes={"begin": start, "other": node})

    with pytest.raises(PipelineStartupError) as refused:
        validate_pipeline_startup(path.parent, path)

    assert "other" in str(refused.value)
    assert "concurrency_key" in str(refused.value)


@pytest.mark.parametrize(
    ("declaration", "supplied"),
    [
        ({"source": "external"}, {"identifiers": ""}),
        ({"source": "external", "default": ""}, None),
        ({"source": "hitl", "hitl_node": "ask"}, None),
    ],
)
def test_an_empty_key_input_is_refused_at_launch_naming_the_input(tmp_path, declaration, supplied):
    nodes = {
        "begin": {
            "type": "start",
            "run_lane": "main",
            "concurrency_key": "lifecycle:${pipeline.identifiers}",
        }
    }
    if declaration["source"] == "hitl":
        nodes["ask"] = {
            "type": "script",
            "interactive": True,
            "script": "true",
            "input": {"upstream": "${nodes.begin.output}"},
        }
    declared = {"identifiers": {"type": "text", "label": "Identifiers", **declaration}}
    path = _write_pipeline(tmp_path / "ws", nodes=nodes, inputs=declared)

    with pytest.raises(RunLaunchError, match="input 'identifiers'"):
        create_test_run(path, path.parent, path.parent / "state.db", inputs=supplied)


def test_the_key_is_resolved_after_input_defaults(tmp_path):
    declared = {
        "identifiers": {
            "type": "text",
            "label": "Identifiers",
            "source": "external",
            "default": "REQ-9",
        }
    }
    path = _write_pipeline(tmp_path / "ws", inputs=declared)
    create_test_run(path, path.parent, path.parent / "state.db")

    with pytest.raises(RunLaunchError, match="lifecycle:REQ-9"):
        _launch(path, "REQ-9")


def test_every_schema_copy_declares_the_property_identically():
    copies = [(_REPOSITORY_ROOT / copy).read_text() for copy in _SCHEMA_COPIES]

    declared = json.loads(copies[0])["definitions"]["node"]["properties"]["concurrency_key"]

    assert declared["type"] == "string"
    assert "'start'" in declared["description"]
    assert len(set(copies)) == 1
