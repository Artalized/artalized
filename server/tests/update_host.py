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

"""A server that can upgrade itself, for the tests of `update.check` and `server.upgrade`.

It is installed as a uv tool, runs as the registered service and asks a loopback package index and
platform manifest. A stand-in for the `artalized` command answers what the server asks it.
"""

import asyncio
import functools
import importlib.util
import json
import sys
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType

import pytest
import websockets

from artalized_pipeline.update_check import check_for_updates
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.server_updates import ServerUpdates
from artalized_server.store import SQLiteStateStore

REPO_ROOT = Path(__file__).resolve().parents[2]
_SITE_MODULE = REPO_ROOT / "pipeline" / "tests" / "_update_site.py"
ADDON_EMAIL = "atlas@addons.example"


def _load_site_module() -> ModuleType:
    """Import the loopback site by path; the pipeline's tests are no installed package."""
    spec = importlib.util.spec_from_file_location("update_site_for_server_tests", _SITE_MODULE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


_site_module = _load_site_module()
_PRIVATE_KEY, _PUBLIC_KEY = _site_module.key_pair()


class _Verifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        emails = {"owner": "owner@example.com", "other": "other@example.com", "addon": ADDON_EMAIL}
        if id_token not in emails:
            raise TokenVerificationError("invalid token")
        return VerifiedIdentity(user_sub=f"{id_token}-sub", email=emails[id_token])


def write_command(directory: Path, name: str, script: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_text(f"#!/bin/sh\n{script}\n")
    (directory / name).chmod(0o755)


class UpdateHost:
    """A server installed as a uv tool that runs as the registered service, and its site."""

    #: What the supervisor does first, as a shell command.
    TAKE_OVER = 'sed -i.old "s/\\"claimed\\": false/\\"claimed\\": true/" "$MARKER"'

    def __init__(self, root: Path, site: object) -> None:
        self.root = root
        self.site = site
        self.home = root / "home"
        self.record = self.home / ".artalized" / "registered-service.json"
        self.upgrade_directory = self.record.parent / "upgrade"
        self.upgrade_directory.mkdir(parents=True)
        self.workspace_settings = root / "workspace" / ".artalized" / "server.json"
        self.workspace_settings.parent.mkdir(parents=True)
        self.prefix = self.home / ".local" / "share" / "uv" / "tools" / "artalized"
        self.commands = self.prefix / "bin"
        self.prefix.mkdir(parents=True)
        write_command(self.commands, "uv", "exit 1")
        self.launches = root / "launches"
        self._registered = True
        self._launcher = self.TAKE_OVER
        self._write_artalized_command()
        self.serve_versions("0.1.0", "0.2.0")

    def register(self, registered: bool) -> None:
        self._registered = registered
        self._write_artalized_command()

    def launch_with(self, script: str) -> None:
        """Let `artalized server start-upgrade` run `script`; `$MARKER` is the marker file."""
        self._launcher = script
        self._write_artalized_command()

    def launched(self) -> list[str]:
        """The arguments of every start of the supervisor so far."""
        return self.launches.read_text().splitlines() if self.launches.exists() else []

    def _write_artalized_command(self) -> None:
        answer = json.dumps({"registered_service": self._registered})
        marker = self.upgrade_directory / "in-progress.json"
        write_command(
            self.commands,
            "artalized",
            f"if [ \"$2\" = registered-service ]; then echo '{answer}'; exit; fi\n"
            f"echo \"$*\" >> '{self.launches}'\nMARKER='{marker}'\n{self._launcher}",
        )

    def serve_versions(self, *versions: str) -> None:
        files = [_site_module.wheel(version) for version in versions]
        self.use_index(self.site.serve_json_index("/simple", files))

    def use_index(self, url: str) -> None:
        (self.prefix / "uv-receipt.toml").write_text(
            '[tool]\nrequirements = [{ name = "artalized" }]\n'
            f'\n[tool.options]\nindex-url = "{url}"\n'
        )

    def install_from_checkout(self) -> None:
        dist_info = (
            self.prefix / "lib" / "python3.12" / "site-packages" / "artalized-0.1.0.dist-info"
        )
        dist_info.mkdir(parents=True)
        (dist_info / "METADATA").write_text(
            "Metadata-Version: 2.1\nName: artalized\nVersion: 0.1.0\n"
        )
        source = {"url": "file:///home/user/artalized", "dir_info": {"editable": True}}
        (dist_info / "direct_url.json").write_text(json.dumps(source))

    def record_upgrade(self, name: str, record: dict) -> None:
        (self.upgrade_directory / name).write_text(json.dumps(record))

    def updates(self, **options: object) -> ServerUpdates:
        environ = {
            "HOME": str(self.home),
            "XDG_CONFIG_DIRS": str(self.root / "system"),
            "PATH": str(self.commands),
        }
        return ServerUpdates(
            running_version="0.1.0",
            settings_files=[self.workspace_settings, self.record],
            upgrade_directory=self.upgrade_directory,
            command_directory=self.commands,
            check=functools.partial(
                check_for_updates,
                prefix=self.prefix,
                environ=environ,
                manifest_url=self.site.manifest_url,
                public_key=_PUBLIC_KEY,
            ),
            **options,
        )


@pytest.fixture(name="host")
def host_fixture(tmp_path: Path) -> Iterator[UpdateHost]:
    with _site_module.update_site() as site:
        site.serve_manifest(_PRIVATE_KEY)
        yield UpdateHost(tmp_path / "host", site)


@pytest.fixture(name="start_api")
async def start_api_fixture(tmp_path: Path):
    started = []

    async def start(updates: ServerUpdates | None, **options: object) -> WebSocketAPI:
        directory = tmp_path / f"server-{len(started)}"
        directory.mkdir()
        store = SQLiteStateStore(db_path=directory / "state.db")
        store.open()
        session_store = SessionStore(directory / "sessions.db")
        session_store.open()
        registry = PipelineRegistry(store)
        api = WebSocketAPI(
            registry,
            store,
            PipelineRunner(registry, pipeline_fn=lambda *_args: None),
            ProjectRegistry(store),
            None,
            RunMonitorStore(
                db_path=directory / "state.db",
                start_gate=updates.run_start_gate if updates is not None else None,
            ),
            artalized_root=directory,
            verifier=_Verifier(),
            session_store=session_store,
            server_updates=updates,
            **options,
        )
        await api.start(host="127.0.0.1", port=0)
        started.append(api)
        return api

    yield start
    for api in started:
        await api.stop()


async def exchange(api_or_port: WebSocketAPI | int, *messages: dict) -> dict:
    """Send the messages one after another on a new connection; returns the last reply."""
    port = api_or_port
    if not isinstance(api_or_port, int):
        port = api_or_port._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        for message in messages:
            await ws.send(json.dumps(message))
            reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
    return reply
