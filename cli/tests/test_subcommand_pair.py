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

"""Tests for `artalized pair` (REQ-UI-080)."""

import io
from argparse import Namespace

import pytest
import segno

from artalized_cli.app import main
from artalized_cli.commands import EXIT_INPUT, EXIT_OK
from artalized_cli.commands import pair as pair_command
from artalized_cli.config import Config
from artalized_cli.pairing import is_loopback, pairing_payload_for


def _expected_qr(payload: str) -> str:
    buffer = io.StringIO()
    segno.make(payload, error="m").terminal(out=buffer, compact=True)
    return buffer.getvalue()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("ws://127.0.0.1:8765", "http://127.0.0.1:8765"),
        ("wss://host.example/", "https://host.example"),
        ("https://user:pw@host:8443/base/?t=1#f", "https://host:8443/base"),
        ("http://192.168.1.10:8765", "http://192.168.1.10:8765"),
    ],
)
def test_payload_mapping(raw: str, expected: str) -> None:
    assert pairing_payload_for(raw) == expected


@pytest.mark.parametrize("raw", ["ftp://x", "http://", "garbage", "", "localhost:8765"])
def test_payload_rejects_invalid(raw: str) -> None:
    with pytest.raises(ValueError):
        pairing_payload_for(raw)


def test_is_loopback() -> None:
    assert is_loopback("http://127.0.0.1:1")
    assert is_loopback("http://localhost")
    assert is_loopback("http://[::1]:1")
    assert not is_loopback("https://abc.trycloudflare.com")


def test_run_with_url_prints_qr_and_address(capsys: pytest.CaptureFixture[str]) -> None:
    payload = "https://abc.trycloudflare.com"
    code = pair_command.run(Namespace(url=payload), None)
    out = capsys.readouterr()
    assert code == EXIT_OK
    assert _expected_qr(payload) in out.out
    assert f"Server URL: {payload}" in out.out
    assert out.err == ""


def test_run_without_url_uses_config_and_warns_on_loopback(
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = Config(server_url="ws://127.0.0.1:8765", session_token="secret-tok")
    code = pair_command.run(Namespace(url=None), config)
    out = capsys.readouterr()
    assert code == EXIT_OK
    assert "Server URL: http://127.0.0.1:8765" in out.out
    assert "loopback" in out.err
    assert "secret-tok" not in out.out + out.err


def test_main_with_url_needs_no_workspace(
    tmp_path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ARTALIZED_SERVER_URL", raising=False)
    assert main(["pair", "--url", "https://x.example"]) == EXIT_OK
    assert "Server URL: https://x.example" in capsys.readouterr().out


def test_main_rejects_invalid_url(
    tmp_path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    assert main(["pair", "--url", "ftp://x"]) == EXIT_INPUT
    assert "error" in capsys.readouterr().err
