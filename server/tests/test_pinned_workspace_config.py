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
"""REQ-PLATFORM-072: a service pinned to a workspace reads its config only from that workspace."""

import json
import os
import socket
from pathlib import Path

import pytest

from artalized_server import __main__ as server_main
from artalized_server.dev_config import (
    DevConfig,
    DevConfigError,
    clear_pinned_endpoint,
    describe_value_sources,
    publish_pinned_endpoint,
    resolve_dev_config,
    withdraw_pinned_endpoint,
)

_HOST = "127.0.0.1"


def _git_workspace(root: Path) -> Path:
    root.mkdir(parents=True)
    (root / ".git").mkdir()
    (root / ".git" / "HEAD").touch()
    return root


def _close(config) -> None:
    if config.pre_bound_socket:
        config.pre_bound_socket.close()


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind((_HOST, 0))
        return probe.getsockname()[1]


def test_pinned_service_reads_port_and_db_from_workspace_dev_json_never_registered_file(
    tmp_path: Path,
) -> None:
    workspace = _git_workspace(tmp_path / "ws")
    (workspace / ".artalized").mkdir()
    port = _free_port()
    db_path = workspace / ".artalized" / "custom.db"
    (workspace / ".artalized" / "dev.json").write_text(
        json.dumps({"port": port, "state_db_path": str(db_path), "workspace_path": str(tmp_path)})
    )
    registered = tmp_path / "registered-service.json"
    registered.write_text(json.dumps({"port": 1234, "state_db_path": "/elsewhere.db"}))

    config = resolve_dev_config(
        cwd=tmp_path,
        host=_HOST,
        cli_port=None,
        cli_db=None,
        config_dir=workspace,
        registered_service_config_path=registered,
    )
    try:
        assert config.port == port
        assert config.state_db_path == db_path
        assert config.pinned_workspace == workspace.resolve()
        sources = "\n".join(describe_value_sources(config))
        assert str(workspace / ".artalized" / "dev.json") in sources
        assert "registered-service.json" not in sources
    finally:
        _close(config)


def test_pinned_service_without_dev_json_creates_it_in_the_workspace_not_an_ancestor(
    tmp_path: Path,
) -> None:
    (tmp_path / ".artalized").mkdir()  # an ancestor's directory must not be adopted
    workspace = _git_workspace(tmp_path / "ws")

    config = resolve_dev_config(
        cwd=tmp_path,
        host=_HOST,
        cli_port=None,
        cli_db=None,
        config_dir=workspace,
        registered_service_config_path=tmp_path / "registered-service.json",
    )
    try:
        assert config.config_path == workspace / ".artalized" / "dev.json"
        assert config.config_path.exists()
        assert not (tmp_path / "registered-service.json").exists()
    finally:
        _close(config)


def test_unpinned_service_still_reads_registered_service_json_and_names_it_as_source(
    tmp_path: Path,
) -> None:
    registered = tmp_path / "registered-service.json"
    registered.write_text(json.dumps({"port": 4321, "state_db_path": str(tmp_path / "x.db")}))
    anchorless = tmp_path / "plain"
    anchorless.mkdir()

    config = resolve_dev_config(
        cwd=anchorless,
        host=_HOST,
        cli_port=None,
        cli_db=None,
        registered_service_config_path=registered,
    )

    assert config.port == 4321
    assert config.pinned_workspace is None
    assert str(registered) in "\n".join(describe_value_sources(config))


def test_port_clash_with_a_live_server_in_the_same_workspace_names_both_servers(
    tmp_path: Path,
) -> None:
    workspace = _git_workspace(tmp_path / "ws")
    (workspace / ".artalized").mkdir()
    with socket.socket() as holder:
        holder.bind((_HOST, 0))
        holder.listen()
        busy_port = holder.getsockname()[1]
        other_pid = os.getppid()  # a live process that is not this one
        (workspace / ".artalized" / "dev.json").write_text(
            json.dumps(
                {
                    "port": busy_port,
                    "state_db_path": str(tmp_path / "s.db"),
                    "workspace_path": str(tmp_path),
                    "server_pid": other_pid,
                    "server_version": "9.9.9",
                }
            )
        )

        with pytest.raises(DevConfigError) as excinfo:
            resolve_dev_config(
                cwd=tmp_path,
                host=_HOST,
                cli_port=None,
                cli_db=None,
                config_dir=workspace,
                registered_service_config_path=tmp_path / "registered-service.json",
            )

    message = str(excinfo.value)
    assert f"pid {other_pid}" in message
    assert f"pid {os.getpid()}" in message
    assert "9.9.9" in message


def test_publish_then_clear_pinned_endpoint_round_trips_and_keeps_operator_keys(
    tmp_path: Path,
) -> None:
    record = tmp_path / "registered-service.json"
    record.write_text(json.dumps({"port": 8765}))

    publish_pinned_endpoint(Path("/work/space"), 5555, 4242, record)
    published = json.loads(record.read_text())
    assert published["pinned_workspace"] == "/work/space"
    assert published["endpoint_port"] == 5555
    assert published["endpoint_pid"] == 4242
    assert published["port"] == 8765

    clear_pinned_endpoint(record)
    assert json.loads(record.read_text()) == {"port": 8765}


def test_a_published_record_is_still_accepted_by_the_unpinned_loader(tmp_path: Path) -> None:
    record = tmp_path / "registered-service.json"
    record.write_text(json.dumps({"port": 8765}))
    publish_pinned_endpoint(Path("/work/space"), 5555, 4242, record)
    plain = tmp_path / "plain"
    plain.mkdir()

    config = resolve_dev_config(
        cwd=plain,
        host=_HOST,
        cli_port=None,
        cli_db=None,
        registered_service_config_path=record,
    )

    assert config.port == 8765


def _published_record(tmp_path: Path) -> Path:
    record = tmp_path / "registered-service.json"
    record.write_text(json.dumps({"port": 8765, "state_db_path": "/x/svc.db", "server_pid": 7}))
    publish_pinned_endpoint(Path("/work/space"), 5555, 4242, record)
    return record


def test_withdraw_with_matching_pid_and_port_removes_the_pin_and_keeps_other_keys(
    tmp_path: Path,
) -> None:
    record = _published_record(tmp_path)

    assert withdraw_pinned_endpoint(5555, 4242, record) is True

    assert json.loads(record.read_text()) == {
        "port": 8765,
        "state_db_path": "/x/svc.db",
        "server_pid": 7,
    }


@pytest.mark.parametrize(("port", "pid"), [(5555, 1), (5556, 4242), (5556, 1)])
def test_withdraw_never_touches_a_pin_another_server_published(
    tmp_path: Path, port: int, pid: int
) -> None:
    record = _published_record(tmp_path)
    before = record.read_bytes()

    assert withdraw_pinned_endpoint(port, pid, record) is False

    assert record.read_bytes() == before


def test_withdraw_leaves_a_legacy_pin_without_endpoint_pid_alone(tmp_path: Path) -> None:
    record = tmp_path / "registered-service.json"
    record.write_text(
        json.dumps({"port": 8765, "pinned_workspace": "/work/space", "endpoint_port": 5555})
    )
    before = record.read_bytes()

    assert withdraw_pinned_endpoint(5555, 4242, record) is False

    assert record.read_bytes() == before


def test_withdraw_does_not_treat_a_boolean_pid_as_a_match(tmp_path: Path) -> None:
    record = tmp_path / "registered-service.json"
    record.write_text(json.dumps({"endpoint_port": 5555, "endpoint_pid": True}))

    assert withdraw_pinned_endpoint(5555, 1, record) is False


def test_withdraw_with_no_record_returns_false_and_creates_nothing(tmp_path: Path) -> None:
    record = tmp_path / "registered-service.json"

    assert withdraw_pinned_endpoint(5555, 4242, record) is False
    assert not record.exists()


def test_clear_pinned_endpoint_also_removes_the_pid(tmp_path: Path) -> None:
    record = _published_record(tmp_path)

    clear_pinned_endpoint(record)

    assert "endpoint_pid" not in json.loads(record.read_text())


def _dev_config(pinned_workspace: Path | None, port: int) -> DevConfig:
    return DevConfig(
        port=port,
        state_db_path=Path("/x/svc.db"),
        workspace_path=Path("/x"),
        config_path=None,
        pre_bound_socket=None,
        pinned_workspace=pinned_workspace,
    )


def test_withdraw_service_endpoint_is_a_no_op_for_an_unpinned_config(monkeypatch) -> None:
    calls: list[tuple[int, int]] = []
    monkeypatch.setattr(
        server_main, "withdraw_pinned_endpoint", lambda port, pid: calls.append((port, pid))
    )

    server_main._withdraw_service_endpoint(_dev_config(None, 5555))

    assert calls == []


def test_withdraw_service_endpoint_passes_this_process_and_port(monkeypatch) -> None:
    calls: list[tuple[int, int]] = []
    monkeypatch.setattr(
        server_main, "withdraw_pinned_endpoint", lambda port, pid: calls.append((port, pid))
    )

    server_main._withdraw_service_endpoint(_dev_config(Path("/work/space"), 5555))

    assert calls == [(5555, os.getpid())]


def test_withdraw_service_endpoint_swallows_a_record_write_failure(monkeypatch, capsys) -> None:
    def failing(port: int, pid: int) -> bool:
        raise OSError("read-only record")

    monkeypatch.setattr(server_main, "withdraw_pinned_endpoint", failing)

    server_main._withdraw_service_endpoint(_dev_config(Path("/work/space"), 5555))

    assert "could not withdraw pinned endpoint" in capsys.readouterr().out


@pytest.mark.parametrize(("restarting", "expected_calls"), [(False, 1), (True, 0)])
def test_a_restart_keeps_the_pin_and_a_final_shutdown_withdraws_it(
    monkeypatch, restarting: bool, expected_calls: int
) -> None:
    calls: list[tuple[int, int]] = []
    monkeypatch.setattr(
        server_main, "withdraw_pinned_endpoint", lambda port, pid: calls.append((port, pid))
    )

    server_main._after_shutdown(_dev_config(Path("/work/space"), 5555), restarting=restarting)

    assert len(calls) == expected_calls
