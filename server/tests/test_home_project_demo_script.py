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

"""Smoke coverage for ``demo/scripts/home_project_demo.py``.

Runs the script's whole walk against an in-process server with a stub ``pipeline_fn``
and a per-test operator home, so the real home is never touched.
"""

import importlib.util
import os
import sys
from pathlib import Path

import websockets
import yaml

from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
_SCRIPT = _REPO_ROOT / "demo" / "scripts" / "home_project_demo.py"
_PIPELINE = _REPO_ROOT / "demo" / "pipelines" / "home-hello.yaml"

sys.path.insert(0, str(_SCRIPT.parent))
_spec = importlib.util.spec_from_file_location("home_project_demo", _SCRIPT)
demo = importlib.util.module_from_spec(_spec)
sys.modules["home_project_demo"] = demo
_spec.loader.exec_module(demo)


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _WorkspaceDeployer:
    def is_git_repo(self, path: Path) -> bool:
        return (path / ".git").exists()

    def git_init(self, path: Path) -> None:
        (path / ".git").mkdir(exist_ok=True)

    def base_deploy(self, path: Path) -> None:
        (path / ".artalized" / "pipelines").mkdir(parents=True, exist_ok=True)
        (path / ".artalized" / "VERSION").write_text("0.1.0\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        return []

    def install_declared_packs(self, path: Path) -> list[str]:
        return []


def test_demo_pipeline_is_a_no_input_script_only_pipeline() -> None:
    pipeline = yaml.safe_load(_PIPELINE.read_text())["pipeline"]

    node_types = {node["type"] for node in pipeline["nodes"].values()}

    assert pipeline["id"] == "home-hello"
    assert node_types == {"start", "script"}
    assert "pack" not in pipeline


async def test_demo_walk_passes_against_a_server(tmp_path, monkeypatch, capsys) -> None:
    operator_home = tmp_path / "operator-home"
    operator_home.mkdir()
    monkeypatch.setenv("HOME", str(operator_home))
    server = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_WorkspaceDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        port = server._api._server.sockets[0].getsockname()[1]
        async with websockets.connect(f"ws://127.0.0.1:{port}") as raw_ws:
            async with demo.Connection(raw_ws) as ws:
                reply = await ws.call({"type": "auth", "id_token": "good"}, "auth_ok")
                assert reply["type"] == "auth_ok", reply
                await demo.run_demo(ws, timeout=30.0)
    finally:
        await server.stop()

    home_workspace = Path(os.path.realpath(operator_home)) / ".artalized" / "home" / "workspace"
    assert (home_workspace / ".artalized" / "pipelines" / "home-hello.yaml").is_file()
    assert "home_project_immutable" in capsys.readouterr().out
