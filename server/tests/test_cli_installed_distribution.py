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

"""The review and stub CLI subprocesses work from an installed distribution.

A module-level constant derived from ``__file__`` is computed at import time, so
the only faithful check is importing ``artalized_server`` from a relocated copy
that has no sibling ``pipeline/`` directory -- the layout of a uv tool install --
and driving the three CLI invocations from there.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import artalized_server

_HARNESS = r"""
import asyncio
import json
import sys
from pathlib import Path

import websockets

import artalized_server.api as api_module
from artalized_server.api import WebSocketAPI
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore
from artalized_server.auth import SessionStore

relocated_site = Path(sys.argv[1]).resolve()
workspace = Path(sys.argv[2])
scratch = Path(sys.argv[3])

module_path = Path(api_module.__file__).resolve()
assert module_path.is_relative_to(relocated_site), module_path
assert not (module_path.parents[2] / "pipeline").exists(), module_path


class _UnusedVerifier:
    def verify(self, id_token):
        raise AssertionError("no_auth connections never verify a token")


class _NoopDeployer:
    def is_git_repo(self, path):
        return False

    def git_init(self, path):
        pass

    def base_deploy(self, path):
        pass

    def install_packs(self, path, pack_names):
        return []


async def main():
    store = SQLiteStateStore(db_path=scratch / "state.db")
    store.open()
    session_store = SessionStore(scratch / "sessions.db")
    session_store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    api = WebSocketAPI(
        registry,
        store,
        runner,
        ProjectRegistry(store),
        _NoopDeployer(),
        RunMonitorStore(db_path=scratch / "state.db"),
        artalized_root=scratch,
        verifier=_UnusedVerifier(),
        session_store=session_store,
        no_auth=True,
    )
    await api.start(host="127.0.0.1", port=0)
    port = api._server.sockets[0].getsockname()[1]
    pipeline_config = ".artalized/pipelines/root.yaml"
    results = {}
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        for request_type in ("review_pipeline", "stub_run_pipeline"):
            await ws.send(
                json.dumps(
                    {
                        "type": request_type,
                        "workspace": str(workspace),
                        "pipeline_config": pipeline_config,
                    }
                )
            )
            results[request_type] = json.loads(await asyncio.wait_for(ws.recv(), timeout=90))
    coverage = await asyncio.to_thread(
        api_module._invoke_stub_coverage_generate_cli,
        workspace,
        workspace / pipeline_config,
    )
    results["coverage"] = coverage if isinstance(coverage, dict) else {"error": coverage.message}
    await api.stop()
    print("HARNESS_RESULT " + json.dumps(results))


asyncio.run(main())
"""


def _build_workspace(workspace: Path) -> None:
    artalized = workspace / ".artalized"
    (artalized / "pipelines").mkdir(parents=True)
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    (artalized / "pipelines" / "root.yaml").write_text(
        "pipeline:\n  id: root\n  nodes:\n    build:\n      type: script\n      script: run.sh\n"
    )


def test_cli_invocations_work_without_a_sibling_pipeline_directory(tmp_path):
    relocated_site = tmp_path / "site"
    shutil.copytree(
        Path(artalized_server.__file__).parent,
        relocated_site / "artalized_server",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _build_workspace(workspace)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    harness = tmp_path / "harness.py"
    harness.write_text(_HARNESS)

    completed = subprocess.run(
        [sys.executable, str(harness), str(relocated_site), str(workspace), str(scratch)],
        env={**os.environ, "PYTHONPATH": str(relocated_site)},
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=240,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    result_line = next(
        line for line in completed.stdout.splitlines() if line.startswith("HARNESS_RESULT ")
    )
    results = json.loads(result_line.removeprefix("HARNESS_RESULT "))
    assert results["review_pipeline"]["type"] == "review_pipeline", results["review_pipeline"]
    assert "report" in results["review_pipeline"]
    assert results["stub_run_pipeline"]["type"] != "error", results["stub_run_pipeline"]
    assert "error" not in results["coverage"], results["coverage"]
    assert "No such file or directory" not in json.dumps(results)
