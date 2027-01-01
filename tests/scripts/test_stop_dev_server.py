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

"""Unit tests for demo/scripts/stop_dev_server.py.

The "no server running" and "server actually stopped" branches are exercised end to
end against a real loopback socket -- that is the point of this script, and a real
listener/kill/re-bind cycle is what a mocked test cannot prove. The permission-denied
and timeout-without-freeing branches are exercised with `os.kill`/`_port_is_free`
patched, since reliably reproducing "kill succeeds but the port never frees" with a
real process would be slow and flaky.
"""

import importlib.util
import json
import socket
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_STOP_SCRIPT = _REPO_ROOT / "demo" / "scripts" / "stop_dev_server.py"

_spec = importlib.util.spec_from_file_location("stop_dev_server", _STOP_SCRIPT)
stop_dev_server = importlib.util.module_from_spec(_spec)
sys.modules["stop_dev_server"] = stop_dev_server
_spec.loader.exec_module(stop_dev_server)


def _free_port() -> int:
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


def _write_dev_json(repo_root: Path, port: int) -> None:
    artalized_dir = repo_root / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "dev.json").write_text(json.dumps({"port": port}))


def test_no_dev_json_reports_no_server_running(tmp_path, capsys):
    exit_code = stop_dev_server.stop_server_on_port(tmp_path)

    assert exit_code == 0
    assert "No server running." in capsys.readouterr().out


def test_dev_json_with_unbound_port_reports_no_server_running(tmp_path, capsys):
    _write_dev_json(tmp_path, _free_port())

    exit_code = stop_dev_server.stop_server_on_port(tmp_path)

    assert exit_code == 0
    assert "No server running." in capsys.readouterr().out


def test_malformed_dev_json_reports_no_server_running(tmp_path, capsys):
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()
    (artalized_dir / "dev.json").write_text("not json")

    exit_code = stop_dev_server.stop_server_on_port(tmp_path)

    assert exit_code == 0
    assert "No server running." in capsys.readouterr().out


def test_real_listener_is_stopped_and_port_freed(tmp_path, capsys):
    """AC-001/AC-002/AC-003: a real process bound to the recorded port is found by
    port (not by process-name) and stopped, with an accurate "stopped" report."""
    port = _free_port()
    listener_code = (
        "import socket, time; "
        "s = socket.socket(socket.AF_INET, socket.SOCK_STREAM); "
        "s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); "
        f"s.bind(('127.0.0.1', {port})); "
        "s.listen(1); "
        "time.sleep(30)"
    )
    listener = subprocess.Popen([sys.executable, "-c", listener_code])
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                probe.connect(("127.0.0.1", port))
            except OSError:
                time.sleep(0.05)
                continue
            finally:
                probe.close()
            break
        else:
            pytest.fail("listener subprocess never became reachable")

        _write_dev_json(tmp_path, port)

        exit_code = stop_dev_server.stop_server_on_port(tmp_path)

        assert exit_code == 0
        assert f"Stopped existing server (PID {listener.pid}, port {port})." in capsys.readouterr().out
        assert stop_dev_server._port_is_free(port)
    finally:
        if listener.poll() is None:
            listener.kill()
        listener.wait(timeout=5)


def test_permission_denied_reports_actionable_error(tmp_path, capsys):
    """AC-004: a holder that cannot be signalled fails with port + PID named."""
    port = _free_port()
    _write_dev_json(tmp_path, port)

    with (
        patch.object(stop_dev_server, "_find_pid_holding_port", return_value=12345),
        patch.object(stop_dev_server.os, "kill", side_effect=PermissionError),
    ):
        exit_code = stop_dev_server.stop_server_on_port(tmp_path)

    assert exit_code == 1
    err = capsys.readouterr().err
    assert str(port) in err
    assert "12345" in err


def test_holder_that_never_frees_the_port_reports_actionable_error(tmp_path, capsys):
    """AC-004: the port is verified free before success is reported; a holder that
    survives the stop attempt fails with port + PID named, not a silent success."""
    port = _free_port()
    _write_dev_json(tmp_path, port)

    with (
        patch.object(stop_dev_server, "_find_pid_holding_port", return_value=12345),
        patch.object(stop_dev_server.os, "kill", return_value=None),
        patch.object(stop_dev_server, "_port_is_free", return_value=False),
    ):
        exit_code = stop_dev_server.stop_server_on_port(
            tmp_path, stop_timeout_seconds=0.3, escalate_after_seconds=0.15, poll_interval_seconds=0.05
        )

    assert exit_code == 1
    err = capsys.readouterr().err
    assert str(port) in err
    assert "12345" in err


def test_unresolved_pid_with_port_still_bound_reports_actionable_error(tmp_path, capsys):
    """bug-001: a socket IS bound to the port but its owning PID could not be
    identified (e.g. /proc/<pid>/fd inaccessible for the matching candidate). This
    must NOT be reported as "No server running." -- that misreport lets the caller
    start a new server against the still-held port, reproducing the pre-fix failure
    this requirement exists to close."""
    port = _free_port()
    _write_dev_json(tmp_path, port)

    with (
        patch.object(stop_dev_server, "_find_pid_holding_port", return_value=stop_dev_server._PID_UNRESOLVED),
        patch.object(stop_dev_server, "_port_is_free", return_value=False),
    ):
        exit_code = stop_dev_server.stop_server_on_port(tmp_path)

    assert exit_code == 1
    out = capsys.readouterr()
    assert "No server running." not in out.out
    assert str(port) in out.err
    assert "unknown" in out.err.lower()


def test_unresolved_pid_with_port_actually_free_reports_no_server_running(tmp_path, capsys):
    """The unresolved-PID sentinel is not itself an error: when the port really is
    free (e.g. the holder exited between the /proc/net/tcp read and the /proc/<pid>/fd
    walk), this must still report "No server running." rather than a false error."""
    port = _free_port()
    _write_dev_json(tmp_path, port)

    with patch.object(stop_dev_server, "_find_pid_holding_port", return_value=stop_dev_server._PID_UNRESOLVED):
        exit_code = stop_dev_server.stop_server_on_port(tmp_path)

    assert exit_code == 0
    assert "No server running." in capsys.readouterr().out


def test_process_already_gone_at_signal_time_reports_no_server_running(tmp_path, capsys):
    port = _free_port()
    _write_dev_json(tmp_path, port)

    with (
        patch.object(stop_dev_server, "_find_pid_holding_port", return_value=12345),
        patch.object(stop_dev_server.os, "kill", side_effect=ProcessLookupError),
    ):
        exit_code = stop_dev_server.stop_server_on_port(tmp_path)

    assert exit_code == 0
    assert "No server running." in capsys.readouterr().out
