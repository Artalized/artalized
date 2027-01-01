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

"""Smoke coverage for ``demo/scripts/personal_pack_demo.py``.

Prepares a demo-owned personal source, starts an in-process server against it with a stub
``pipeline_fn`` and a per-test operator home, registers a project, and runs the script's whole
check, so the real home and its ``~/.artalized/packs`` are never read.
"""

import importlib.util
import sys
from pathlib import Path

import websockets
import yaml

from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR, PERSONAL_PACK_SOURCE_ENV_VAR

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
_SCRIPT = _REPO_ROOT / "demo" / "scripts" / "personal_pack_demo.py"
_PIPELINE = _REPO_ROOT / "demo" / "pipelines" / "personal-hello.yaml"

sys.path.insert(0, str(_SCRIPT.parent))
_spec = importlib.util.spec_from_file_location("personal_pack_demo", _SCRIPT)
demo = importlib.util.module_from_spec(_spec)
sys.modules["personal_pack_demo"] = demo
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
        return list(pack_names)

    def install_declared_packs(self, path: Path) -> list[str]:
        return []


def test_demo_pipeline_is_a_no_input_script_only_pipeline() -> None:
    pipeline = yaml.safe_load(_PIPELINE.read_text())["pipeline"]

    node_types = {node["type"] for node in pipeline["nodes"].values()}

    assert pipeline["id"] == "personal-hello"
    assert node_types == {"start", "script"}


def test_prepare_builds_the_sample_pack_in_the_demo_owned_source(tmp_path) -> None:
    source = tmp_path / "demo-source"

    pack_root = demo.prepare_demo_source(source)
    demo.prepare_demo_source(source)

    assert pack_root == source / "demo-personal"
    assert (pack_root / "manifest.json").is_file()
    assert (pack_root / "pipelines" / "personal-hello.yaml").read_text() == (_PIPELINE.read_text())
    assert (pack_root / "scripts" / "confine.sh").stat().st_mode & 0o111


async def test_demo_check_passes_against_a_server_started_with_the_demo_source(
    tmp_path, monkeypatch, capsys
) -> None:
    operator_home = tmp_path / "operator-home"
    operator_home.mkdir()
    monkeypatch.setenv("HOME", str(operator_home))
    platform = tmp_path / "platform" / "packs"
    platform.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(platform))
    source = tmp_path / "demo-source"
    monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(source))
    demo.prepare_demo_source(source)
    project_workspace = tmp_path / "demo-project"
    project_workspace.mkdir()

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
                added = await ws.call(
                    {
                        "type": "add_project",
                        "name": "demo-project",
                        "workspace_path": str(project_workspace),
                        "packs": [],
                    },
                    "project_added",
                )
                assert added["type"] == "project_added", added
                await demo.run_check(ws, timeout=30.0)
    finally:
        await server.stop()

    output = capsys.readouterr().out
    assert "provenance personal" in output
    assert "nothing named demo-personal was written" in output
