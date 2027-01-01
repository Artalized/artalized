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

"""Home project demo and scripted check.

Walks the server's fixed home project, the registration for pipelines that belong to
no other project:

1. ``list_projects`` returns exactly one entry marked ``home: true``.
2. ``install_packs`` with no packs creates the home workspace on first use.
3. The ``home-hello`` demo pipeline is copied into the home workspace and registered.
4. The pipeline is triggered with no working directory (no ``invocation_context``) and
   the run completes.
5. ``rename_project`` and ``remove_project`` on the home project are refused with
   ``home_project_immutable``.

The pipeline is a no-LLM script pipeline. The script exits non-zero on any mismatch, so
it doubles as a scripted check. It writes into the home workspace of the machine the
server runs on, so run it against a local demo server.

Usage:
    python demo/scripts/home_project_demo.py [--url ws://127.0.0.1:8765] \\
        [--session-token <token>] [--timeout 60]
"""

import argparse
import asyncio
import shutil
import sys
from pathlib import Path

import websockets

sys.path.insert(0, str(Path(__file__).resolve().parent))

from trigger_and_watch import (  # noqa: E402
    Connection,
    authenticate,
    trigger_run,
    watch_run,
)

_DEFAULT_URL = "ws://127.0.0.1:8765"
_PIPELINE_FILE = "home-hello.yaml"
_PIPELINE_SOURCE = Path(__file__).resolve().parent.parent / "pipelines" / _PIPELINE_FILE
_PIPELINE_CONFIG = f".artalized/pipelines/{_PIPELINE_FILE}"
_IMMUTABLE_CODE = "home_project_immutable"


class DemoMismatch(RuntimeError):
    """An observation did not match what the home project contract promises."""


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise DemoMismatch(message)
    print(f"ok: {message}")


async def find_home_project(ws: Connection) -> dict:
    reply = await ws.call({"type": "list_projects"}, "projects_list")
    if reply.get("type") != "projects_list":
        raise DemoMismatch(f"list_projects failed: {reply}")
    homes = [project for project in reply["projects"] if project.get("home") is True]
    expect(len(homes) == 1, "list_projects returns exactly one project marked home")
    return homes[0]


async def ensure_home_workspace(ws: Connection, home: dict) -> Path:
    reply = await ws.call(
        {"type": "install_packs", "project_id": home["id"], "packs": []}, "packs_installed"
    )
    if reply.get("type") != "packs_installed":
        raise DemoMismatch(f"install_packs failed: {reply}")
    workspace = Path(home["workspace_path"])
    expect(workspace.is_dir(), f"the home workspace exists after first use: {workspace}")
    return workspace


async def register_home_pipeline(ws: Connection, workspace: Path) -> str:
    """Copy the demo pipeline into the home workspace and register it once."""
    target = workspace / _PIPELINE_CONFIG
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(_PIPELINE_SOURCE, target)

    listing = await ws.call({"type": "list_pipelines", "name": target.stem}, "pipelines_list")
    existing = [
        pipeline
        for pipeline in listing.get("pipelines", [])
        if pipeline.get("workspace_path") == str(workspace)
        and pipeline.get("pipeline_config") == _PIPELINE_CONFIG
    ]
    if existing:
        return existing[0]["id"]

    reply = await ws.call(
        {
            "type": "register_pipeline",
            "workspace": str(workspace),
            "pipeline_config": _PIPELINE_CONFIG,
        },
        "pipeline_registered",
    )
    if reply.get("type") != "pipeline_registered":
        raise DemoMismatch(f"register_pipeline failed: {reply}")
    return reply["pipeline_id"]


async def run_without_working_directory(ws: Connection, pipeline_id: str, timeout: float) -> None:
    run_id = await trigger_run(ws, pipeline_id)
    summary = await watch_run(ws, run_id, pipeline_id=pipeline_id, timeout=timeout)
    expect(summary["final_status"] == "completed", "the home run, triggered with no cwd, completed")


async def expect_refused(ws: Connection, request: dict, action: str) -> None:
    reply = await ws.call(request, "project_renamed", "project_removed")
    expect(
        reply.get("type") == "error" and reply.get("code") == _IMMUTABLE_CODE,
        f"{action} on the home project is refused with {_IMMUTABLE_CODE}",
    )
    print(f"refusal: {reply.get('message')}")


async def run_demo(ws: Connection, timeout: float) -> None:
    home = await find_home_project(ws)
    print(f"home project: {home['name']} at {home['workspace_path']}")

    workspace = await ensure_home_workspace(ws, home)
    pipeline_id = await register_home_pipeline(ws, workspace)
    await run_without_working_directory(ws, pipeline_id, timeout)

    await expect_refused(
        ws, {"type": "rename_project", "project_id": home["id"], "name": "renamed"}, "rename"
    )
    await expect_refused(ws, {"type": "remove_project", "project_id": home["id"]}, "remove")


async def main_async(arguments: argparse.Namespace) -> int:
    async with websockets.connect(arguments.url) as raw_ws, Connection(raw_ws) as ws:
        await authenticate(ws, arguments.session_token)
        try:
            await run_demo(ws, arguments.timeout)
        except (DemoMismatch, RuntimeError) as mismatch:
            print(f"FAIL: {mismatch}", file=sys.stderr)
            return 1
    print("home project demo passed")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default=_DEFAULT_URL)
    parser.add_argument("--session-token", default="")
    parser.add_argument("--timeout", type=float, default=60.0)
    return asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    sys.exit(main())
