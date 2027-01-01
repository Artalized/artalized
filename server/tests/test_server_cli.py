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

"""CLI startup tests for the no-auth loopback guard (REQ-PIPELINE-044 AC-009/AC-010).

The guard runs before any socket bind, so these subprocess invocations exit
immediately and never start a listening server.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

from artalized_pipeline import platform_version as platform_version_module
from artalized_pipeline.drained_process import DrainedProcess
from artalized_server import __main__ as server_main
from artalized_server.__main__ import _build_parser, _resolve_startup_policy
from artalized_server.auth_mode import AuthMode
from artalized_server.public_api import PUBLIC_API_MAJOR
from artalized_server.server_config import ServerConfig

_SERVER_DIR = Path(__file__).resolve().parent.parent


def _run_server(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "artalized_server", *args],
        cwd=_SERVER_DIR,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_no_auth_cli_with_non_loopback_host_refused(tmp_path):
    # --config-dir points at a dir with no .artalized/, so dev-config resolution
    # would fall back — but the guard fires first and aborts.
    result = _run_server("--no-auth", "--host", "0.0.0.0", "--config-dir", str(tmp_path / "none"))
    assert result.returncode != 0
    assert "non-loopback" in result.stderr


def test_no_auth_from_server_json_with_non_loopback_host_refused(tmp_path):
    # Proves server.json `no_auth: true` is read AND feeds the guard (config-sourced).
    (tmp_path / ".artalized").mkdir()
    (tmp_path / ".artalized" / "server.json").write_text('{"no_auth": true}')
    result = _run_server("--host", "0.0.0.0", "--config-dir", str(tmp_path))
    assert result.returncode != 0
    assert "non-loopback" in result.stderr


def test_invalid_server_json_aborts_with_clear_error(tmp_path):
    (tmp_path / ".artalized").mkdir()
    (tmp_path / ".artalized" / "server.json").write_text('{"bogus_key": 1}')
    result = _run_server("--config-dir", str(tmp_path))
    assert result.returncode != 0
    assert "unknown key" in result.stderr


# --- --version (REQ-PLATFORM-041 AC-004: reports version + public API major) ---------


def test_version_flag_reports_distribution_version_and_public_api_major():
    result = _run_server("--version")
    assert result.returncode == 0
    assert "artalized-server" in result.stdout
    assert f"public API major {PUBLIC_API_MAJOR}" in result.stdout
    assert re.search(r"^artalized-server \S+ beta \(", result.stdout, re.MULTILINE)
    for placeholder in ("${", "{{", "}}", "<"):
        assert placeholder not in result.stdout


def _only_the_platform_distribution(name: str) -> str:
    """importlib.metadata.version stand-in for a release install: only `artalized` exists."""
    if name != "artalized":
        raise platform_version_module.PackageNotFoundError(name)
    return "9.9.9"


def _no_distribution(name: str) -> str:
    raise platform_version_module.PackageNotFoundError(name)


def test_version_string_reads_the_installed_artalized_distribution(monkeypatch):
    monkeypatch.setattr(
        platform_version_module, "_installed_version", _only_the_platform_distribution
    )
    assert (
        server_main._version_string()
        == f"artalized-server 9.9.9 beta (public API major {PUBLIC_API_MAJOR})"
    )


def test_version_string_falls_back_when_distribution_metadata_is_absent(monkeypatch):
    monkeypatch.setattr(platform_version_module, "_installed_version", _no_distribution)
    assert (
        server_main._version_string()
        == f"artalized-server 0.0.0+unknown beta (public API major {PUBLIC_API_MAJOR})"
    )


# --- Startup-policy precedence: CLI > server.json > built-in default ---------


def test_cli_auth_overrides_server_json_no_auth():
    # The safety escape hatch: --auth forces authentication on even when
    # server.json sets no_auth: true.
    policy = _resolve_startup_policy(None, None, None, None, True, None, ServerConfig(no_auth=True))
    assert policy.no_auth is False


def test_cli_no_auth_overrides_server_json_auth():
    policy = _resolve_startup_policy(
        None, None, None, None, False, None, ServerConfig(no_auth=False)
    )
    assert policy.no_auth is True


def test_no_auth_flag_absent_defers_to_server_json():
    assert (
        _resolve_startup_policy(
            None, None, None, None, None, None, ServerConfig(no_auth=True)
        ).no_auth
        is True
    )
    assert (
        _resolve_startup_policy(
            None, None, None, None, None, None, ServerConfig(no_auth=False)
        ).no_auth
        is False
    )


def test_empty_host_falls_through_to_default():
    # An empty --host must not bind INADDR_ANY; it falls through to the default.
    assert (
        _resolve_startup_policy("", None, None, None, None, None, ServerConfig()).host
        == "127.0.0.1"
    )


def test_host_precedence_cli_over_config_over_default():
    assert (
        _resolve_startup_policy(
            "localhost", None, None, None, None, None, ServerConfig(host="::1")
        ).host
        == "localhost"
    )
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, ServerConfig(host="::1")).host
        == "::1"
    )
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, ServerConfig()).host
        == "127.0.0.1"
    )


def test_hitl_interval_and_owner_email_precedence():
    cfg = ServerConfig(hitl_interval=9, owner_email="cfg@x.com")
    cli = _resolve_startup_policy(None, 3, "cli@x.com", None, None, None, cfg)
    assert cli.hitl_interval == 3 and cli.owner_email == "cli@x.com"
    deferred = _resolve_startup_policy(None, None, None, None, None, None, cfg)
    assert deferred.hitl_interval == 9 and deferred.owner_email == "cfg@x.com"
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, ServerConfig()).hitl_interval
        == 1
    )


def test_auth_mode_env_over_config_over_default():
    cfg = ServerConfig(auth_mode=AuthMode.OAUTH_PERSONAL)
    # Env wins over server.json.
    assert (
        _resolve_startup_policy(None, None, None, None, None, "api-key", cfg).auth_mode
        is AuthMode.API_KEY
    )
    # server.json wins over the built-in default when no env is set.
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, cfg).auth_mode
        is AuthMode.OAUTH_PERSONAL
    )
    # Built-in default applies when neither is set.
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, ServerConfig()).auth_mode
        is AuthMode.OAUTH_PERSONAL
    )


def test_owner_subject_precedence_cli_over_config():
    cfg = ServerConfig(owner_subject="cfg-sub")
    # CLI wins over server.json.
    assert (
        _resolve_startup_policy(None, None, None, "cli-sub", None, None, cfg).owner_subject
        == "cli-sub"
    )
    # server.json applies when no CLI value is supplied.
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, cfg).owner_subject == "cfg-sub"
    )
    # Unset when neither is supplied.
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, ServerConfig()).owner_subject
        is None
    )


# --- REQ-SERVER-027: registration policy resolution + fail-fast at startup ---


def test_registration_policy_defaults_to_owner_only_when_unset():
    from artalized_server.registration_policy import RegistrationPolicy

    policy = _resolve_startup_policy(None, None, None, None, None, None, ServerConfig())
    assert policy.registration_policy is RegistrationPolicy.OWNER_ONLY
    assert policy.registration_allowlist is None


def test_registration_policy_sourced_from_server_json():
    from artalized_server.registration_policy import RegistrationPolicy

    cfg = ServerConfig(
        registration_policy=RegistrationPolicy.ALLOWLISTED,
        registration_allowlist=frozenset({"dev@example.com"}),
    )
    resolved = _resolve_startup_policy(None, None, None, None, None, None, cfg)
    assert resolved.registration_policy is RegistrationPolicy.ALLOWLISTED
    assert resolved.registration_allowlist == frozenset({"dev@example.com"})


def test_invalid_registration_policy_aborts_startup_naming_value(tmp_path):
    (tmp_path / ".artalized").mkdir()
    (tmp_path / ".artalized" / "server.json").write_text('{"registration_policy": "everyone"}')
    result = _run_server("--config-dir", str(tmp_path))
    assert result.returncode != 0
    assert "everyone" in result.stderr


# --- REQ-PLATFORM-045: remote-access mode resolution + fail-fast guards ---


def test_remote_access_defaults_to_false():
    policy = _resolve_startup_policy(None, None, None, None, None, None, ServerConfig())
    assert policy.remote_access is False


def test_remote_access_cli_overrides_server_json():
    cfg = ServerConfig(remote_access=True)
    # CLI --no-remote-access (False) wins over server.json remote_access: true.
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, cfg, False).remote_access
        is False
    )
    # server.json applies when no CLI value is supplied.
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, cfg, None).remote_access is True
    )


def test_remote_access_cli_true_overrides_server_json_false():
    cfg = ServerConfig(remote_access=False)
    assert (
        _resolve_startup_policy(None, None, None, None, None, None, cfg, True).remote_access is True
    )


def test_remote_access_with_no_auth_refused(tmp_path):
    result = _run_server(
        "--remote-access",
        "--no-auth",
        "--config-dir",
        str(tmp_path / "none"),
    )
    assert result.returncode != 0
    assert "refuses to combine with no-auth" in result.stderr


def test_remote_access_from_server_json_with_cli_no_auth_refused(tmp_path):
    # Proves server.json `remote_access: true` is read AND feeds the guard.
    (tmp_path / ".artalized").mkdir()
    (tmp_path / ".artalized" / "server.json").write_text('{"remote_access": true}')
    result = _run_server("--no-auth", "--config-dir", str(tmp_path))
    assert result.returncode != 0
    assert "refuses to combine with no-auth" in result.stderr


def test_remote_access_without_owner_subject_refused(tmp_path):
    result = _run_server(
        "--remote-access",
        "--config-dir",
        str(tmp_path / "none"),
    )
    assert result.returncode != 0
    assert "requires --owner-subject" in result.stderr


def test_remote_access_with_auth_and_owner_subject_binds(tmp_path, isolated_environment_snapshot):
    # A server started with all the required flags does not hit either
    # fail-fast guard and actually binds -- proven by capturing the startup
    # banner. `-u` forces unbuffered stdout so the banner reaches the pipe
    # immediately rather than sitting in the child's block-buffer until exit
    # (the process otherwise runs until a signal, so it never exits on its
    # own for a normal `subprocess.run(timeout=...)` to observe).
    proc = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--remote-access",
            "--auth",
            "--owner-subject",
            "fixture-sub",
            "--port",
            "0",
            "--config-dir",
            str(tmp_path / "none"),
        ],
        cwd=_SERVER_DIR,
        # The anchorless start reads and writes ~/.artalized/registered-service.json;
        # the isolated environment has an empty HOME and none of the harness
        # variables, whatever shell launched the suite.
        env=isolated_environment_snapshot,
    )
    try:
        # Wait for the banner itself rather than a fixed delay: the server's startup time
        # grows with the load of the machine, and a fixed delay then ends before the banner.
        proc.wait_for_line("Artalized server running on", timeout=60)
    finally:
        proc.stop()
    output = proc.output()
    assert "Artalized server running on" in output, output
    assert "REMOTE ACCESS MODE" in output, output


class TestArtalizedRootFlag:
    """The server needs to be told where the source `packs/` tree lives.

    It defaults to the working directory, which is wrong whenever the server is
    started from somewhere other than the Artalized root -- and then no pack is
    listable or installable.
    """

    def test_defaults_to_none_so_the_caller_falls_back_to_cwd(self):
        assert _build_parser().parse_args([]).artalized_root is None

    def test_parses_an_explicit_root_as_a_path(self, tmp_path):
        args = _build_parser().parse_args(["--artalized-root", str(tmp_path)])

        assert args.artalized_root == Path(tmp_path)


# REQ-PLATFORM-050: managed-tunnel startup refusals (all before any bind).


def _run_server_env(args, env_overrides):
    import os

    env = {**os.environ, **env_overrides}
    return subprocess.run(
        [sys.executable, "-m", "artalized_server", *args],
        cwd=_SERVER_DIR,
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )


def _tunnel_base_args(tmp_path):
    return ["--config-dir", str(tmp_path), "--owner-subject", "sub-1"]


def test_tunnel_without_remote_access_refused(tmp_path):
    result = _run_server(*_tunnel_base_args(tmp_path), "--tunnel", "cloudflare", "--tunnel-quick")
    assert result.returncode != 0
    assert "--remote-access" in result.stderr


def test_tunnel_unnamed_non_quick_refused(tmp_path):
    result = _run_server(*_tunnel_base_args(tmp_path), "--remote-access", "--tunnel", "cloudflare")
    assert result.returncode != 0
    assert "--tunnel-quick" in result.stderr
    assert "doc/remote-access.md" in result.stderr


def test_tunnel_cloudflared_absent_refused(tmp_path):
    empty = tmp_path / "emptybin"
    empty.mkdir()
    result = _run_server_env(
        [
            *_tunnel_base_args(tmp_path),
            "--remote-access",
            "--tunnel",
            "cloudflare",
            "--tunnel-quick",
        ],
        {"PATH": str(empty)},
    )
    assert result.returncode != 0
    assert "cloudflared" in result.stderr
    assert "doc/remote-access.md" in result.stderr


def test_tunnel_named_without_credentials_refused(tmp_path):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    fake = bindir / "cloudflared"
    fake.write_text("#!/bin/sh\nexit 0\n")
    fake.chmod(0o755)
    home = tmp_path / "home"
    home.mkdir()
    result = _run_server_env(
        [
            *_tunnel_base_args(tmp_path),
            "--remote-access",
            "--tunnel",
            "cloudflare",
            "--tunnel-name",
            "n",
            "--tunnel-hostname",
            "h.example.com",
        ],
        {"PATH": f"{bindir}:/usr/bin:/bin", "HOME": str(home), "TUNNEL_ORIGIN_CERT": ""},
    )
    assert result.returncode != 0
    assert "cert.pem" in result.stderr


def test_tunnel_from_server_json_feeds_guard(tmp_path):
    (tmp_path / ".artalized").mkdir()
    (tmp_path / ".artalized" / "server.json").write_text('{"tunnel": "cloudflare"}')
    result = _run_server("--config-dir", str(tmp_path), "--owner-subject", "sub-1")
    assert result.returncode != 0
    assert "--remote-access" in result.stderr


def test_tunnel_with_no_auth_keeps_existing_guard_message(tmp_path):
    result = _run_server(
        *_tunnel_base_args(tmp_path),
        "--remote-access",
        "--no-auth",
        "--tunnel",
        "cloudflare",
        "--tunnel-quick",
    )
    assert result.returncode != 0
    assert "no-auth" in result.stderr


# REQ-PLATFORM-050 AC-005: with a fake cloudflared on PATH, a refusal is provably the
# policy guard (not a missing binary) and cloudflared is never spawned.


def _run_refusal_with_fake_cloudflared(tmp_path, args):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    (bindir / "cloudflared").symlink_to(
        _SERVER_DIR.parent / "demo" / "scripts" / "fake_cloudflared.py"
    )
    state_dir = tmp_path / "fake-state"
    result = _run_server_env(
        ["--config-dir", str(tmp_path / "none"), *args],
        {
            "PATH": f"{bindir}{os.pathsep}{Path(sys.executable).parent}{os.pathsep}{os.environ.get('PATH', '')}",
            "FAKE_CLOUDFLARED_STATE_DIR": str(state_dir),
        },
    )
    return result, state_dir


def test_tunnel_with_auth_but_without_remote_access_refused_before_spawn(tmp_path):
    result, state_dir = _run_refusal_with_fake_cloudflared(
        tmp_path,
        ["--tunnel", "cloudflare", "--tunnel-quick", "--auth", "--owner-subject", "x"],
    )
    assert result.returncode != 0
    assert "--remote-access" in result.stderr
    assert not (state_dir / "pid").exists()


def test_tunnel_with_remote_access_and_no_auth_refused_before_spawn(tmp_path):
    result, state_dir = _run_refusal_with_fake_cloudflared(
        tmp_path,
        ["--remote-access", "--no-auth", "--tunnel", "cloudflare", "--tunnel-quick"],
    )
    assert result.returncode != 0
    assert "refuses to combine with no-auth" in result.stderr
    assert not (state_dir / "pid").exists()


def test_tunnel_with_remote_access_without_owner_subject_refused_before_spawn(tmp_path):
    result, state_dir = _run_refusal_with_fake_cloudflared(
        tmp_path,
        ["--remote-access", "--tunnel", "cloudflare", "--tunnel-quick"],
    )
    assert result.returncode != 0
    assert "requires --owner-subject" in result.stderr
    assert not (state_dir / "pid").exists()
