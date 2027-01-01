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
"""REQ-PLATFORM-072: the CLI states which workspace and server it resolved, and from where."""

import json
import socket
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import server as _server_command  # noqa: F401  (bind stdio defaults)
from artalized_cli.config import ENV_SERVER_URL, describe_resolution, load_config
from artalized_cli.dev_server_discovery import discover_registered_service_url


@pytest.fixture(autouse=True)
def _no_ambient_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ENV_SERVER_URL, raising=False)


def _workspace_with_dev_json(root: Path, port: int) -> Path:
    root.mkdir()
    (root / ".git").mkdir()
    (root / ".git" / "HEAD").touch()
    (root / ".artalized").mkdir()
    (root / ".artalized" / "dev.json").write_text(json.dumps({"port": port}))
    return root


def test_dev_json_resolution_names_its_workspace_and_source(tmp_path: Path) -> None:
    workspace = _workspace_with_dev_json(tmp_path / "ws", 7001)

    config = load_config(tmp_path / "absent.toml", start=workspace)

    line = describe_resolution(config)
    assert config.workspace_path == str(workspace)
    assert "ws://127.0.0.1:7001" in line
    assert str(workspace) in line
    assert ".artalized/dev.json" in line


@pytest.fixture
def live_port() -> Iterator[int]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        yield listener.getsockname()[1]


@pytest.fixture
def dead_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_pinned_service_record_resolves_from_any_directory_and_names_the_workspace(
    tmp_path: Path, live_port: int
) -> None:
    record = tmp_path / "registered-service.json"
    record.write_text(
        json.dumps({"port": 8765, "endpoint_port": live_port, "pinned_workspace": "/work/space"})
    )
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()

    config = load_config(
        tmp_path / "absent.toml", start=elsewhere, registered_service_config_path=record
    )

    assert config.server_url == f"ws://127.0.0.1:{live_port}"
    assert config.workspace_path == "/work/space"
    assert "registered service" in describe_resolution(config)
    assert discover_registered_service_url(record) == f"ws://127.0.0.1:{live_port}"


def test_a_dead_pin_resolves_the_registered_service_and_not_the_dead_pins_workspace(
    tmp_path: Path, dead_port: int
) -> None:
    record = tmp_path / "registered-service.json"
    record.write_text(
        json.dumps({"port": 8765, "endpoint_port": dead_port, "pinned_workspace": "/work/space"})
    )
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()

    config = load_config(
        tmp_path / "absent.toml", start=elsewhere, registered_service_config_path=record
    )

    assert config.server_url == "ws://127.0.0.1:8765"
    assert config.workspace_path != "/work/space"
    assert config.workspace_path is None
    assert "/work/space" not in describe_resolution(config)


def test_unpinned_record_keeps_resolving_its_port(tmp_path: Path) -> None:
    record = tmp_path / "registered-service.json"
    record.write_text(json.dumps({"port": 8765}))

    assert discover_registered_service_url(record) == "ws://127.0.0.1:8765"


def test_explicit_workspace_override_starts_discovery_there(tmp_path: Path) -> None:
    workspace = _workspace_with_dev_json(tmp_path / "ws", 7003)
    other = _workspace_with_dev_json(tmp_path / "other", 7004)

    chosen = load_config(tmp_path / "absent.toml", start=workspace)
    overridden = load_config(tmp_path / "absent.toml", start=other)

    assert chosen.server_url.endswith(":7003")
    assert overridden.server_url.endswith(":7004")


def test_global_workspace_flag_parses_apart_from_install_workspace() -> None:
    parsed = build_arg_parser().parse_args(["--workspace", "/a", "server", "install"])
    assert parsed.resolve_workspace == "/a"
    assert parsed.workspace is None

    parsed = build_arg_parser().parse_args(["server", "install", "--workspace", "/b"])
    assert parsed.workspace == "/b"
    assert parsed.resolve_workspace is None


def test_service_registration_needs_no_resolvable_server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artalized_cli import app
    from artalized_cli.config import NoServerEndpointResolvedError

    def _unresolvable(**_kwargs: object) -> None:
        raise NoServerEndpointResolvedError(str(tmp_path))

    monkeypatch.setattr(app, "load_config", _unresolvable)

    code = app.main(["server", "install", "--workspace", str(tmp_path / "missing")])

    assert code == 1  # the invalid workspace is reported; resolution did not abort first
    assert app.main(["server", "restart", "--yes"]) == 2


def test_doctor_runs_and_reports_when_no_server_endpoint_resolves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from artalized_cli import app
    from artalized_cli.commands import doctor as doctor_command
    from artalized_cli.config import Config, NoServerEndpointResolvedError

    def _unresolvable(**_kwargs: object) -> None:
        raise NoServerEndpointResolvedError(str(tmp_path))

    reached: list[Config] = []

    def _doctor_run(_args: object, config: Config, **_kwargs: object) -> int:
        reached.append(config)
        return 1  # the unreachable server is one failed check, not a refusal to run

    monkeypatch.setattr(app, "load_config", _unresolvable)
    monkeypatch.setattr(doctor_command, "run", _doctor_run)

    code = app.main(["doctor"])

    assert code == 1
    assert reached == [Config()]
    assert "no_server_endpoint" not in capsys.readouterr().err
