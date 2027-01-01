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

from pathlib import Path

import pytest

from artalized_cli.config import (
    NoServerEndpointResolvedError,
    RemoteHostNotAllowedError,
    load_config,
    validate_localhost_url,
)


class TestLoadConfig:
    def test_fails_fast_when_file_missing_and_nothing_else_resolves(self, tmp_path: Path) -> None:
        # AC-004: no config.toml, no dev.json discoverable from `start` (tmp_path is
        # outside any git workspace) -- there is no fallback left to silently apply.
        with pytest.raises(NoServerEndpointResolvedError) as excinfo:
            load_config(tmp_path / "nonexistent.toml", start=tmp_path)

        assert excinfo.value.code == "no_server_endpoint"
        assert str(tmp_path) in str(excinfo.value)

    def test_reads_server_url_from_file(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')

        config = load_config(config_file, start=tmp_path)

        assert config.server_url == "ws://localhost:9999"

    def test_fails_fast_when_server_section_missing(self, tmp_path: Path) -> None:
        # AC-004: a config.toml that never names a `[server] url` is not a
        # configured fallback either -- it degrades the same as a missing file.
        config_file = tmp_path / "config.toml"
        config_file.write_text("[other]\nkey = 1\n")

        with pytest.raises(NoServerEndpointResolvedError):
            load_config(config_file, start=tmp_path)

    def test_fails_fast_when_url_key_missing(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text("[server]\nother = true\n")

        with pytest.raises(NoServerEndpointResolvedError):
            load_config(config_file, start=tmp_path)

    def test_reads_session_token_from_auth_section(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text(
            '[server]\nurl = "ws://127.0.0.1:8765"\n[auth]\nsession_token = "my-token"\n'
        )

        config = load_config(config_file, start=tmp_path)

        assert config.session_token == "my-token"

    def test_session_token_defaults_to_none(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://127.0.0.1:8765"\n')

        config = load_config(config_file, start=tmp_path)

        assert config.session_token is None

    def test_empty_session_token_falls_back_to_none(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text(
            '[server]\nurl = "ws://127.0.0.1:8765"\n[auth]\nsession_token = ""\n'
        )

        config = load_config(config_file, start=tmp_path)

        assert config.session_token is None

    def test_rejects_non_localhost_url_in_config(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://artalized.example.com:8765"\n')

        with pytest.raises(RemoteHostNotAllowedError) as excinfo:
            load_config(config_file, start=tmp_path)

        assert excinfo.value.host == "artalized.example.com"
        assert excinfo.value.code == "non_localhost_address"


class TestValidateLocalhostUrl:
    @pytest.mark.parametrize(
        "url",
        [
            "ws://127.0.0.1:8765",
            "ws://localhost:8765",
            "ws://[::1]:8765",
            "wss://localhost",
            "ws://127.0.0.1",
        ],
    )
    def test_accepts_allowed_localhost_inputs(self, url: str) -> None:
        assert validate_localhost_url(url) == url

    @pytest.mark.parametrize(
        "url,expected_host",
        [
            ("ws://192.168.1.10:8765", "192.168.1.10"),
            ("ws://artalized.example.com:8765", "artalized.example.com"),
            ("ws://10.0.0.1:8765", "10.0.0.1"),
            ("ws://[2001:db8::1]:8765", "2001:db8::1"),
            ("ws://127.0.0.2:8765", "127.0.0.2"),
        ],
    )
    def test_rejects_non_localhost_inputs(self, url: str, expected_host: str) -> None:
        with pytest.raises(RemoteHostNotAllowedError) as excinfo:
            validate_localhost_url(url)
        assert excinfo.value.host == expected_host
        assert excinfo.value.url == url
        assert excinfo.value.code == "non_localhost_address"
        # The message must surface the rejected host and the allowlist so the
        # user can correct their configuration without consulting the spec.
        message = str(excinfo.value)
        assert expected_host in message
        assert "127.0.0.1" in message
        assert "localhost" in message
        assert "::1" in message

    def test_rejects_url_without_host(self) -> None:
        with pytest.raises(RemoteHostNotAllowedError):
            validate_localhost_url("not-a-url")
