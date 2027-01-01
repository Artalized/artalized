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

import subprocess
import urllib.request
from pathlib import Path

import pytest

from artalized_server.server_config import ServerConfig
from artalized_server.tunnel_config import (
    TunnelConfigError,
    TunnelSettings,
    preflight_tunnel_prerequisites,
    resolve_tunnel_settings,
    validate_tunnel_settings,
)


def _settings(**overrides):
    base = dict(provider="cloudflare", name=None, hostname=None, quick=False, credentials_file=None)
    base.update(overrides)
    return TunnelSettings(**base)


def test_disabled_when_no_provider():
    assert resolve_tunnel_settings(ServerConfig()) is None


def test_config_only_values_used():
    config = ServerConfig(tunnel="cloudflare", tunnel_name="n", tunnel_hostname="h.example.com")
    settings = resolve_tunnel_settings(config)
    assert (settings.name, settings.hostname, settings.quick) == ("n", "h.example.com", False)


def test_cli_overrides_config():
    config = ServerConfig(tunnel="cloudflare", tunnel_name="n", tunnel_quick=False)
    settings = resolve_tunnel_settings(
        config, cli_name="other", cli_hostname="x.example.com", cli_quick=True
    )
    assert (settings.name, settings.hostname, settings.quick) == ("other", "x.example.com", True)


def test_cli_provider_enables_without_config():
    settings = resolve_tunnel_settings(ServerConfig(), cli_tunnel="cloudflare", cli_quick=True)
    assert settings.quick is True


def test_credentials_file_resolved_to_path():
    settings = resolve_tunnel_settings(
        ServerConfig(), cli_tunnel="cloudflare", cli_credentials_file="/x/c.json"
    )
    assert settings.credentials_file == Path("/x/c.json")


def test_requires_remote_access():
    with pytest.raises(TunnelConfigError, match="--remote-access"):
        validate_tunnel_settings(_settings(quick=True), remote_access=False)


def test_unnamed_non_quick_explains_both_paths():
    with pytest.raises(TunnelConfigError) as info:
        validate_tunnel_settings(_settings(), remote_access=True)
    message = str(info.value)
    for fragment in (
        "cloudflared tunnel login",
        "cloudflared tunnel create",
        "route dns",
        "--tunnel-quick",
        "doc/remote-access.md",
    ):
        assert fragment in message


def test_name_without_hostname_refused():
    with pytest.raises(TunnelConfigError, match="--tunnel-hostname"):
        validate_tunnel_settings(_settings(name="n"), remote_access=True)


def test_name_and_quick_refused():
    with pytest.raises(TunnelConfigError, match="mutually exclusive"):
        validate_tunnel_settings(_settings(name="n", hostname="h", quick=True), remote_access=True)


def test_valid_settings_pass():
    validate_tunnel_settings(_settings(name="n", hostname="h"), remote_access=True)
    validate_tunnel_settings(_settings(quick=True), remote_access=True)


def test_preflight_missing_binary(tmp_path):
    with pytest.raises(TunnelConfigError) as info:
        preflight_tunnel_prerequisites(_settings(quick=True), which=lambda _: None, home=tmp_path)
    assert "cloudflared" in str(info.value)
    assert "doc/remote-access.md" in str(info.value)


def test_preflight_quick_skips_credentials(tmp_path):
    result = preflight_tunnel_prerequisites(
        _settings(quick=True), which=lambda _: "/usr/bin/cloudflared", home=tmp_path
    )
    assert result == Path("/usr/bin/cloudflared")


def test_preflight_named_without_cert_refused(tmp_path, monkeypatch):
    monkeypatch.delenv("TUNNEL_ORIGIN_CERT", raising=False)
    with pytest.raises(TunnelConfigError, match="cert.pem"):
        preflight_tunnel_prerequisites(
            _settings(name="n", hostname="h"), which=lambda _: "/usr/bin/cloudflared", home=tmp_path
        )


def test_preflight_named_with_default_dir_cert(tmp_path, monkeypatch):
    monkeypatch.delenv("TUNNEL_ORIGIN_CERT", raising=False)
    (tmp_path / ".cloudflared").mkdir()
    (tmp_path / ".cloudflared" / "cert.pem").write_text("x")
    preflight_tunnel_prerequisites(
        _settings(name="n", hostname="h"), which=lambda _: "/usr/bin/cloudflared", home=tmp_path
    )


def test_preflight_named_with_env_cert(tmp_path, monkeypatch):
    cert = tmp_path / "elsewhere.pem"
    cert.write_text("x")
    monkeypatch.setenv("TUNNEL_ORIGIN_CERT", str(cert))
    preflight_tunnel_prerequisites(
        _settings(name="n", hostname="h"), which=lambda _: "/usr/bin/cloudflared", home=tmp_path
    )


def test_preflight_credentials_file_must_exist(tmp_path):
    missing = tmp_path / "missing.json"
    with pytest.raises(TunnelConfigError, match="missing.json"):
        preflight_tunnel_prerequisites(
            _settings(name="n", hostname="h", credentials_file=missing),
            which=lambda _: "/usr/bin/cloudflared",
            home=tmp_path,
        )


def test_preflight_executes_and_fetches_nothing(tmp_path, monkeypatch):
    def forbidden(*_a, **_k):
        raise AssertionError("preflight must not execute or fetch anything")

    monkeypatch.setattr(subprocess, "run", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    preflight_tunnel_prerequisites(
        _settings(quick=True), which=lambda _: "/usr/bin/cloudflared", home=tmp_path
    )
