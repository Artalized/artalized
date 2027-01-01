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

"""Personal pack source demo and scripted check.

A personal pack source holds the operator's own packs, and the server resolves it for every
registered project. This script has two subcommands:

``prepare``
    Creates a **demo-owned** personal source (never the operator's real
    ``~/.artalized/packs``) holding one sample pack, ``demo-personal``, whose single pipeline
    is ``demo/pipelines/personal-hello.yaml`` with its script
    ``demo/scripts/personal_confine.sh``. ``demo/launch.sh`` runs it and starts the server
    with ``ARTALIZED_PERSONAL_PACK_SOURCE`` pointing at the result. The server reads the source
    when it starts, so the source must exist before the server does.

``check`` (the default)
    Walks a server started that way:

    1. ``list_installed_packs`` for every project lists ``demo-personal`` with
       ``provenance: personal``, with no install step.
    2. ``list_pipelines`` for every project lists ``personal-hello`` with
       ``provenance: personal``.
    3. ``personal-hello`` runs in the first non-home project and completes; its node reports
       that the personal source is read-only to it.
    4. Nothing named after the personal pack exists in any project's workspace.

The script exits non-zero on any mismatch, so it doubles as a scripted check.

Usage:
    python demo/scripts/personal_pack_demo.py prepare [--source DIR]
    python demo/scripts/personal_pack_demo.py [check] [--url ws://127.0.0.1:8765] \\
        [--session-token <token>] [--timeout 60]
"""

import argparse
import asyncio
import json
import os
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
_SOURCE_ENV_VAR = "ARTALIZED_PERSONAL_PACK_SOURCE"
_DEFAULT_DEMO_SOURCE = Path("/tmp/artalized-demo-personal-packs")
_PACK_NAME = "demo-personal"
_PIPELINE_NAME = "personal-hello"
_PIPELINE_SOURCE = Path(__file__).resolve().parent.parent / "pipelines" / f"{_PIPELINE_NAME}.yaml"
_CONFINE_SOURCE = Path(__file__).resolve().parent / "personal_confine.sh"
_PERSONAL = "personal"


class DemoMismatch(RuntimeError):
    """An observation did not match what the personal pack source contract promises."""


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise DemoMismatch(message)
    print(f"ok: {message}")


def demo_source() -> Path:
    """The demo-owned personal source: the environment's, else a fixed scratch directory."""
    override = os.environ.get(_SOURCE_ENV_VAR, "").strip()
    return Path(override) if override else _DEFAULT_DEMO_SOURCE


def prepare_demo_source(source: Path) -> Path:
    """Write the sample pack into *source*, replacing any earlier copy; return the pack root."""
    pack_root = source / _PACK_NAME
    shutil.rmtree(pack_root, ignore_errors=True)
    pipelines = pack_root / "pipelines"
    pipelines.mkdir(parents=True)
    manifest = {
        "name": _PACK_NAME,
        "version": "0.1.0",
        "description": "Demo sample pack kept in the demo-owned personal pack source",
    }
    (pack_root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    shutil.copyfile(_PIPELINE_SOURCE, pipelines / _PIPELINE_SOURCE.name)
    scripts = pack_root / "scripts"
    scripts.mkdir()
    shutil.copyfile(_CONFINE_SOURCE, scripts / "confine.sh")
    (scripts / "confine.sh").chmod(0o755)
    return pack_root


async def list_projects(ws: Connection) -> list[dict]:
    reply = await ws.call({"type": "list_projects"}, "projects_list")
    if reply.get("type") != "projects_list":
        raise DemoMismatch(f"list_projects failed: {reply}")
    return reply["projects"]


async def check_pack_listing(ws: Connection, project: dict) -> None:
    reply = await ws.call(
        {"type": "list_installed_packs", "workspace": project["workspace_path"]},
        "installed_packs_list",
    )
    packs = {entry["name"]: entry for entry in reply.get("packs", [])}
    entry = packs.get(_PACK_NAME)
    expect(
        entry is not None and entry.get("provenance") == _PERSONAL,
        f"{project['name']}: {_PACK_NAME} is listed with provenance {_PERSONAL}, no install step",
    )


async def check_pipeline_listing(ws: Connection, project: dict) -> str:
    reply = await ws.call({"type": "list_pipelines", "project_id": project["id"]}, "pipelines_list")
    matching = [p for p in reply.get("pipelines", []) if p.get("name") == _PIPELINE_NAME]
    expect(
        len(matching) == 1 and matching[0].get("provenance") == _PERSONAL,
        f"{project['name']}: {_PIPELINE_NAME} is registered with provenance {_PERSONAL}",
    )
    return matching[0]["id"]


def check_nothing_written(project: dict) -> None:
    workspace = Path(project["workspace_path"])
    config_root = Path(project.get("config_root") or workspace / ".artalized")
    written = [
        str(path)
        for root in (workspace, config_root)
        if root.is_dir()
        for path in root.rglob(f"*{_PACK_NAME}*")
    ]
    expect(not written, f"{project['name']}: nothing named {_PACK_NAME} was written ({written})")


async def run_in_project(ws: Connection, pipeline_id: str, project: dict, timeout: float) -> None:
    run_id = await trigger_run(ws, pipeline_id)
    summary = await watch_run(ws, run_id, pipeline_id=pipeline_id, timeout=timeout)
    expect(
        summary["final_status"] == "completed",
        f"{_PIPELINE_NAME} ran and completed in {project['name']}",
    )


async def run_check(ws: Connection, timeout: float) -> None:
    projects = await list_projects(ws)
    expect(bool(projects), "the server lists at least one project")
    pipeline_ids: dict[str, str] = {}
    for project in projects:
        await check_pack_listing(ws, project)
        pipeline_ids[project["id"]] = await check_pipeline_listing(ws, project)

    runnable = next((project for project in projects if not project.get("home")), None)
    if runnable is None:
        raise DemoMismatch("no non-home project is registered to run the pipeline in")
    await run_in_project(ws, pipeline_ids[runnable["id"]], runnable, timeout)

    for project in projects:
        check_nothing_written(project)


async def check_async(arguments: argparse.Namespace) -> int:
    async with websockets.connect(arguments.url) as raw_ws, Connection(raw_ws) as ws:
        await authenticate(ws, arguments.session_token)
        try:
            await run_check(ws, arguments.timeout)
        except (DemoMismatch, RuntimeError) as mismatch:
            print(f"FAIL: {mismatch}", file=sys.stderr)
            return 1
    print("personal pack source demo passed")
    return 0


def prepare_main(arguments: argparse.Namespace) -> int:
    source = arguments.source if arguments.source is not None else demo_source()
    pack_root = prepare_demo_source(source)
    print(f"demo personal pack source ready: {source} (pack {pack_root.name})")
    print(f"start the server with {_SOURCE_ENV_VAR}={source}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    subparsers = parser.add_subparsers(dest="command")

    prepare = subparsers.add_parser("prepare", help="create the demo-owned personal source")
    prepare.add_argument("--source", type=Path, default=None)

    check = subparsers.add_parser("check", help="check a server started with the demo source")
    for target in (parser, check):
        target.add_argument("--url", default=_DEFAULT_URL)
        target.add_argument("--session-token", default="")
        target.add_argument("--timeout", type=float, default=60.0)
    return parser


def main() -> int:
    arguments = build_parser().parse_args()
    if arguments.command == "prepare":
        return prepare_main(arguments)
    return asyncio.run(check_async(arguments))


if __name__ == "__main__":
    sys.exit(main())
