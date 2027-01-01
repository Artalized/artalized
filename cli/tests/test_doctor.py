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

"""Unit coverage for the pure ``doctor`` helpers (classification, port comparison,
declared-vs-installed diff), independent of the async connection orchestration.

End-to-end ``artalized doctor`` subcommand coverage (including exit codes and the
server-reachability check) lives in ``test_subcommand_doctor.py``.
"""

import json
import os
import sqlite3
import time
from pathlib import Path

import pytest

from artalized_cli.commands.doctor import (
    DeploymentState,
    _check_declared_vs_installed_packs,
    _check_deployment_state,
    _check_engine_oauth_session,
    _check_host_credential,
    _check_pack_oauth_grant,
    _check_personal_pack_source,
    _check_project_ignore_mode,
    _check_sandbox,
    _check_server_url_matches_running_port,
    _check_stale_server,
    _check_system_python,
    _classify_deployment_state,
    _format_report,
    _resolve_workspace_root,
    _url_port,
)
from artalized_cli.config import Config
from artalized_pipeline import host_claude_session
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.python_prerequisite import PythonPrerequisite

_RUNNING_VERSION = "0.1.0"


def _write_deps(artalized_dir: Path, packs: list[str]) -> None:
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "dependencies.json").write_text(json.dumps({"packs": packs}))


def _write_version(artalized_dir: Path, version: str) -> None:
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "VERSION").write_text(f"{version}\n")


def _make_declared_pack_source(artalized_root: Path, pack_name: str) -> None:
    (artalized_root / "packs" / pack_name).mkdir(parents=True)


def _make_installed_pack(workspace: Path, pack_name: str, manifest: dict | None = None) -> None:
    pack_dir = workspace / ".artalized" / "packs" / pack_name
    pack_dir.mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(json.dumps(manifest or {"name": pack_name}))


class TestUrlPort:
    def test_extracts_port(self) -> None:
        assert _url_port("ws://127.0.0.1:8765") == 8765

    def test_returns_none_when_absent(self) -> None:
        assert _url_port("ws://127.0.0.1") is None


class TestResolveWorkspaceRoot:
    def test_finds_nearest_ancestor_with_artalized(self, tmp_path: Path) -> None:
        root = tmp_path / "ws"
        (root / ".artalized").mkdir(parents=True)
        nested = root / "sub" / "dir"
        nested.mkdir(parents=True)

        assert _resolve_workspace_root(nested) == root

    def test_falls_back_to_start_when_no_ancestor_has_artalized(self, tmp_path: Path) -> None:
        nested = tmp_path / "sub" / "dir"
        nested.mkdir(parents=True)

        assert _resolve_workspace_root(nested) == nested.resolve()


class TestClassifyDeploymentState:
    def test_missing_when_no_artalized_directory(self, tmp_path: Path) -> None:
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.MISSING
        assert detail is None

    def test_corrupt_when_version_file_absent(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.CORRUPT
        assert "VERSION" in detail

    def test_corrupt_when_version_file_empty(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir()
        (artalized_dir / "VERSION").write_text("")
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.CORRUPT
        assert "empty" in detail

    def test_corrupt_when_version_file_not_utf8(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir()
        (artalized_dir / "VERSION").write_bytes(b"\xff\xfe\x00invalid")
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.CORRUPT
        assert "VERSION" in detail

    def test_corrupt_when_dependencies_json_malformed(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        _write_version(artalized_dir, _RUNNING_VERSION)
        (artalized_dir / "dependencies.json").write_text("not json")
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.CORRUPT
        assert "dependencies.json" in detail

    def test_corrupt_when_installed_pack_missing_manifest(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        _write_version(artalized_dir, _RUNNING_VERSION)
        (artalized_dir / "packs" / "git-ops").mkdir(parents=True)
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.CORRUPT
        assert "git-ops" in detail
        assert "manifest.json" in detail

    def test_corrupt_when_installed_pack_manifest_unreadable(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        _write_version(artalized_dir, _RUNNING_VERSION)
        pack_dir = artalized_dir / "packs" / "git-ops"
        pack_dir.mkdir(parents=True)
        (pack_dir / "manifest.json").write_text("not json")
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.CORRUPT
        assert "git-ops" in detail

    def test_outdated_when_version_does_not_match_running(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        _write_version(artalized_dir, "0.0.1")
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.OUTDATED
        assert "0.0.1" in detail
        assert _RUNNING_VERSION in detail

    def test_valid_when_version_matches_and_no_corruption(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        _write_version(artalized_dir, _RUNNING_VERSION)
        _make_installed_pack(tmp_path, "git-ops")
        state, detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.VALID
        assert detail is None

    def test_valid_with_no_dependencies_json_and_no_installed_packs(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        _write_version(artalized_dir, _RUNNING_VERSION)
        state, _detail = _classify_deployment_state(tmp_path, _RUNNING_VERSION)
        assert state == DeploymentState.VALID


class TestHomeDirectory:
    """The home directory holds the owner's settings, and is not a project."""

    @pytest.fixture(params=[True, False], ids=["after a first start", "before a first start"])
    def home(self, request, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.delenv("ARTALIZED_PERSONAL_PACK_SOURCE", raising=False)
        if request.param:
            (tmp_path / ".artalized" / "packs").mkdir(parents=True)
        return tmp_path

    def test_is_not_reported_as_a_broken_project(self, home: Path) -> None:
        result = _check_deployment_state(home, _RUNNING_VERSION)

        assert result.passed is True
        assert "is not a project" in result.detail

    def test_may_hold_the_personal_packs(self, home: Path) -> None:
        assert _check_personal_pack_source(home).passed is True

    def test_is_checked_as_a_project_once_it_was_deployed(self, home: Path) -> None:
        _write_version(home / ".artalized", "0.0.1")

        assert _check_deployment_state(home, _RUNNING_VERSION).passed is False


class TestCheckDeploymentState:
    def test_reports_pass_on_valid(self, tmp_path: Path) -> None:
        _write_version(tmp_path / ".artalized", _RUNNING_VERSION)
        result = _check_deployment_state(tmp_path, _RUNNING_VERSION)
        assert result.passed is True
        assert "valid" in result.detail

    def test_reports_fail_with_remediation_on_missing(self, tmp_path: Path) -> None:
        result = _check_deployment_state(tmp_path, _RUNNING_VERSION)
        assert result.passed is False
        assert "missing" in result.detail
        assert f"artalized-engine deploy {tmp_path}" in result.detail

    def test_the_remediation_names_a_root_outside_the_repository(
        self, tmp_path: Path, request: pytest.FixtureRequest
    ) -> None:
        workspace = tmp_path / "project"
        root = tmp_path / "owner settings" / "project"
        _write_version(root, "0.0.1")
        bind_config_root(workspace, root)
        request.addfinalizer(lambda: unbind_config_root(workspace))

        result = _check_deployment_state(workspace, _RUNNING_VERSION)

        assert "outdated" in result.detail
        assert f"artalized-engine --config-root '{root}' deploy {workspace}" in result.detail

    def test_reports_fail_with_remediation_on_outdated(self, tmp_path: Path) -> None:
        _write_version(tmp_path / ".artalized", "0.0.1")
        result = _check_deployment_state(tmp_path, _RUNNING_VERSION)
        assert result.passed is False
        assert "outdated" in result.detail
        assert f"artalized-engine deploy {tmp_path}" in result.detail


class TestCheckDeclaredVsInstalledPacks:
    def test_pass_when_no_dependencies_file(self, tmp_path: Path) -> None:
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is True
        assert "No packs declared" in result.detail

    def test_pass_when_all_declared_packs_installed(self, tmp_path: Path) -> None:
        _write_deps(tmp_path / ".artalized", ["git-ops"])
        _make_installed_pack(tmp_path, "git-ops")
        # resolve_missing_packs validates every bare-name declared pack against
        # <artalized_root>/packs/<name> up front, independent of install state
        # (see pipeline/artalized_pipeline/pack_dependencies.py); with
        # workspace_root == artalized_root here, that source copy must exist too.
        _make_declared_pack_source(tmp_path, "git-ops")
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is True
        assert "git-ops" in result.detail

    def test_pass_when_a_declared_first_party_pack_is_not_installed(self, tmp_path: Path) -> None:
        # REQ-PLATFORM-031: a bare name resolves from the platform pack source,
        # so an absent workspace copy is the expected state, not a finding.
        _write_deps(tmp_path / ".artalized", ["git-ops"])
        _make_declared_pack_source(tmp_path, "git-ops")
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is True
        assert "git-ops" in result.detail

    def test_fail_names_missing_pack_and_remediation(self, tmp_path: Path) -> None:
        _write_deps(
            tmp_path / ".artalized",
            [
                {
                    "name": "branch-ops",
                    "origin": "https://packs.example.com/branch-ops.tar.gz",
                    "sha256": "a" * 64,
                }
            ],
        )
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is False
        assert "branch-ops" in result.detail
        assert f"artalized-engine install-packs {tmp_path} --packs branch-ops" in result.detail

    def test_fail_when_dependencies_json_malformed(self, tmp_path: Path) -> None:
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir()
        (artalized_dir / "dependencies.json").write_text("not json")
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is False
        assert "Could not read declared packs" in result.detail

    def test_fail_when_declared_bare_pack_unresolvable_in_source(self, tmp_path: Path) -> None:
        # A bare-name declared pack that is neither installed nor present under
        # <artalized_root>/packs/ cannot be resolved by resolve_missing_packs;
        # doctor reports this as a FAIL rather than propagating the exception
        # (the demo/setup.sh-style topology this degrades gracefully for — see
        # task-01.md Rationale).
        _write_deps(tmp_path / ".artalized", ["ghost-pack"])
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is False
        assert "ghost-pack" in result.detail

    def test_fail_when_a_referenced_pack_checkout_is_missing(self, tmp_path: Path) -> None:
        # REQ-PLATFORM-070: a referenced pack is never installed, so the missing-pack
        # classification skips it; the doctor still reports an absent checkout, as startup does.
        (tmp_path / ".artalized").mkdir(parents=True)
        (tmp_path / ".artalized" / "dependencies.json").write_text(
            json.dumps(
                {
                    "packs": [
                        {
                            "name": "ref-pack",
                            "git": "https://example.invalid/ref-pack.git",
                            "ref": "a" * 40,
                            "checkout": str(tmp_path / "absent-checkout"),
                        }
                    ]
                }
            )
        )
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is False
        assert "Referenced pack unusable" in result.detail
        assert "https://example.invalid/ref-pack.git" in result.detail

    def test_pass_when_a_referenced_pack_checkout_holds_the_pack(self, tmp_path: Path) -> None:
        checkout = tmp_path / "checkout"
        checkout.mkdir()
        (checkout / "manifest.json").write_text(json.dumps({"name": "ref-pack"}))
        (tmp_path / ".artalized").mkdir(parents=True)
        (tmp_path / ".artalized" / "dependencies.json").write_text(
            json.dumps(
                {
                    "packs": [
                        {
                            "name": "ref-pack",
                            "git": "https://example.invalid/ref-pack.git",
                            "ref": "a" * 40,
                            "checkout": str(checkout),
                        }
                    ]
                }
            )
        )
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is True
        assert "ref-pack" in result.detail

    def test_ignores_declared_packs_that_declare_an_origin(self, tmp_path: Path) -> None:
        # An origin-bearing declared pack is never looked up locally by
        # resolve_missing_packs; this just proves the helper composes with such
        # entries without raising (fetch/verify is out of scope for AC-004).
        _write_deps(
            tmp_path / ".artalized",
            [
                {
                    "name": "remote-pack",
                    "git": "https://example.invalid/remote-pack.git",
                    "ref": "a" * 40,
                }
            ],
        )
        result = _check_declared_vs_installed_packs(tmp_path, tmp_path)
        assert result.passed is False
        assert "remote-pack" in result.detail


class TestCheckServerUrlMatchesRunningPort:
    def test_pass_when_no_dev_json(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        config = Config(server_url="ws://127.0.0.1:8765")
        result = _check_server_url_matches_running_port(config, tmp_path)
        assert result.passed is True
        assert "nothing to compare" in result.detail

    def test_pass_when_ports_match(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir()
        (artalized_dir / "dev.json").write_text(json.dumps({"port": 9100}))
        config = Config(server_url="ws://127.0.0.1:9100")
        result = _check_server_url_matches_running_port(config, tmp_path)
        assert result.passed is True
        assert "9100" in result.detail

    def test_fail_names_correct_port_on_mismatch(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir()
        (artalized_dir / "dev.json").write_text(json.dumps({"port": 9100}))
        config = Config(server_url="ws://127.0.0.1:6000")
        result = _check_server_url_matches_running_port(config, tmp_path)
        assert result.passed is False
        assert "6000" in result.detail
        assert "9100" in result.detail


class TestCheckPackSource:
    def test_passes_naming_each_resolving_layer(self, monkeypatch, tmp_path: Path) -> None:
        from artalized_cli.commands import doctor
        from artalized_pipeline.platform_root import (
            PlatformRootLayer,
            PlatformRootResolution,
        )

        for layer in PlatformRootLayer:
            resolution = PlatformRootResolution(tmp_path, layer, tmp_path / "packs")
            monkeypatch.setattr(
                doctor, "locate_platform_root", lambda explicit_root=None, r=resolution: r
            )
            result = doctor._check_pack_source(None)
            assert result.passed
            assert layer.label in result.detail
            assert str(tmp_path / "packs") in result.detail

    def test_explicit_root_passes_with_explicit_label(self, tmp_path: Path) -> None:
        from artalized_cli.commands.doctor import _check_pack_source

        (tmp_path / "packs").mkdir()
        result = _check_pack_source(tmp_path)
        assert result.passed
        assert "explicit --artalized-root" in result.detail

    def test_not_found_lists_every_searched_path_and_remedy(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        from artalized_cli.commands import doctor
        from artalized_pipeline.platform_root import PlatformRootNotFound

        searched = [tmp_path / "a", tmp_path / "b", tmp_path / "c"]

        def _raise(explicit_root=None):
            raise PlatformRootNotFound(searched, "artalized-packs is not installed")

        monkeypatch.setattr(doctor, "locate_platform_root", _raise)
        result = doctor._check_pack_source(None)
        assert not result.passed
        for path in searched:
            assert str(path) in result.detail
        assert "artalized-packs is not installed" in result.detail
        assert "uv tool install --reinstall artalized" in result.detail
        assert "--artalized-root" in result.detail

    def test_unusable_explicit_root_fails_naming_path(self, tmp_path: Path) -> None:
        from artalized_cli.commands.doctor import _check_pack_source

        result = _check_pack_source(tmp_path)
        assert not result.passed
        assert str(tmp_path) in result.detail
        assert "readable `packs/`" in result.detail


def _write_dev_json(workspace: Path, record: dict) -> None:
    (workspace / ".git").mkdir(exist_ok=True)
    (workspace / ".git" / "HEAD").touch()
    (workspace / ".artalized").mkdir(exist_ok=True)
    (workspace / ".artalized" / "dev.json").write_text(json.dumps(record))


def _make_installed_server(
    root: Path, version: str, distribution: str = "artalized-server"
) -> Path:
    dist_info = root / f"{distribution.replace('-', '_')}-{version}.dist-info"
    dist_info.mkdir(parents=True)
    (dist_info / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: {distribution}\nVersion: {version}\n"
    )
    return root


class TestCheckStaleServer:
    def test_pass_when_no_dev_json(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        result = _check_stale_server(tmp_path)
        assert result.name == "server-version"
        assert result.passed is True
        assert "no running server" in result.detail

    def test_pass_when_recorded_pid_is_dead(self, tmp_path: Path) -> None:
        _write_dev_json(tmp_path, {"port": 1, "server_pid": 2**22 + 12345})
        result = _check_stale_server(tmp_path)
        assert result.passed is True
        assert "no longer running" in result.detail

    @pytest.mark.skipif(os.name == "nt", reason="pid probe is POSIX only")
    def test_pass_when_live_server_matches_installed(self, tmp_path: Path) -> None:
        site = _make_installed_server(tmp_path / "site", "1.2.0")
        _write_dev_json(
            tmp_path,
            {
                "port": 1,
                "server_pid": os.getpid(),
                "server_version": "1.2.0",
                "server_install_path": str(site),
            },
        )
        result = _check_stale_server(tmp_path)
        assert result.passed is True
        assert "1.2.0" in result.detail

    @pytest.mark.skipif(os.name == "nt", reason="pid probe is POSIX only")
    def test_fail_when_running_older_than_installed(self, tmp_path: Path) -> None:
        site = _make_installed_server(tmp_path / "site", "1.10.0")
        _write_dev_json(
            tmp_path,
            {
                "port": 1,
                "server_pid": os.getpid(),
                "server_version": "1.9.0",
                "server_started_at": "2026-01-01T00:00:00",
                "server_install_path": str(site),
            },
        )
        result = _check_stale_server(tmp_path)
        assert result.passed is False
        assert "1.9.0" in result.detail
        assert "1.10.0" in result.detail
        assert "artalized server restart" in result.detail

    @pytest.mark.skipif(os.name == "nt", reason="pid probe is POSIX only")
    def test_reads_a_release_install_of_the_artalized_distribution(self, tmp_path: Path) -> None:
        site = _make_installed_server(tmp_path / "site", "1.10.0", distribution="artalized")
        _write_dev_json(
            tmp_path,
            {
                "port": 1,
                "server_pid": os.getpid(),
                "server_version": "1.9.0",
                "server_install_path": str(site),
            },
        )
        result = _check_stale_server(tmp_path)
        assert result.passed is False
        assert "1.10.0" in result.detail

    @pytest.mark.skipif(os.name == "nt", reason="pid probe is POSIX only")
    def test_fail_when_live_server_has_no_recorded_version(self, tmp_path: Path) -> None:
        _write_dev_json(tmp_path, {"port": 1, "server_pid": os.getpid()})
        result = _check_stale_server(tmp_path)
        assert result.passed is False
        assert "artalized server restart" in result.detail

    @pytest.mark.skipif(os.name == "nt", reason="pid probe is POSIX only")
    def test_writer_reader_field_names_agree(self, tmp_path: Path) -> None:
        dev_config = pytest.importorskip("artalized_server.dev_config")
        from datetime import datetime, timezone

        site = _make_installed_server(tmp_path / "site", "2.0.0")
        _write_dev_json(tmp_path, {"port": 1})
        dev_config.record_server_runtime(
            tmp_path / ".artalized" / "dev.json",
            version="1.0.0",
            pid=os.getpid(),
            started_at=datetime.now(timezone.utc),
            install_path=site,
        )
        result = _check_stale_server(tmp_path)
        assert result.passed is False
        assert "1.0.0" in result.detail
        assert "2.0.0" in result.detail


_AUTH_ENV_VARS = (
    "ARTALIZED_SANDBOX_OAUTH_SESSION",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "CLAUDE_CONFIG_DIR",
    "ARTALIZED_OAUTH_MIN_REMAINING_SECONDS",
)


@pytest.fixture
def isolated_auth_env(monkeypatch, tmp_path: Path) -> Path:
    """Redirect HOME and CLAUDE_CONFIG_DIR so the real ~/.claude is never read."""
    for var in _AUTH_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home / ".claude"))
    return home


def _make_grants_db(path: Path, packs: list[str]) -> None:
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE pack_capability_grants (pack TEXT NOT NULL DEFAULT '', "
        "capability TEXT NOT NULL, granted_at TEXT NOT NULL, PRIMARY KEY (pack, capability))"
    )
    for pack in packs:
        conn.execute(
            "INSERT INTO pack_capability_grants VALUES (?, 'oauth_session', 'now')", (pack,)
        )
    conn.commit()
    conn.close()


def _write_credentials(home: Path, expires_in_seconds: float) -> None:
    config_dir = home / ".claude"
    config_dir.mkdir(exist_ok=True)
    (config_dir / ".credentials.json").write_text(
        json.dumps({"claudeAiOauth": {"expiresAt": (time.time() + expires_in_seconds) * 1000}})
    )


class TestEngineOauthSessionCheck:
    def test_granted_by_default(self, isolated_auth_env, tmp_path: Path) -> None:
        result = _check_engine_oauth_session(tmp_path)
        assert result.passed is True
        assert "built-in default" in result.detail

    def test_denied_fails_with_remedy(self, isolated_auth_env, monkeypatch, tmp_path: Path) -> None:
        monkeypatch.setenv("ARTALIZED_SANDBOX_OAUTH_SESSION", "denied")
        result = _check_engine_oauth_session(tmp_path)
        assert result.passed is False
        assert "sandbox_oauth_session" in result.detail
        assert "artalized server restart" in result.detail

    def test_granted_via_env_names_source(self, isolated_auth_env, monkeypatch, tmp_path) -> None:
        monkeypatch.setenv("ARTALIZED_SANDBOX_OAUTH_SESSION", "granted")
        result = _check_engine_oauth_session(tmp_path)
        assert result.passed is True
        assert "ARTALIZED_SANDBOX_OAUTH_SESSION" in result.detail

    def test_granted_via_file_names_source(self, isolated_auth_env, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        local = tmp_path / ".artalized" / "server.local.json"
        local.write_text('{"sandbox_oauth_session": "granted"}')
        result = _check_engine_oauth_session(tmp_path)
        assert result.passed is True
        assert "server.local.json" in result.detail

    def test_malformed_file_fails_with_remedy(self, isolated_auth_env, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        (tmp_path / ".artalized" / "server.local.json").write_text("{not json")
        result = _check_engine_oauth_session(tmp_path)
        assert result.passed is False
        assert "granted" in result.detail

    def test_bad_env_value_fails(self, isolated_auth_env, monkeypatch, tmp_path: Path) -> None:
        monkeypatch.setenv("ARTALIZED_SANDBOX_OAUTH_SESSION", "grantd")
        result = _check_engine_oauth_session(tmp_path)
        assert result.passed is False
        assert "grantd" in result.detail


class TestPackOauthGrantCheck:
    def _workspace(self, tmp_path: Path, packs: list[str], db_packs: list[str] | None):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        for pack in packs:
            (workspace / ".artalized" / "packs-fetched" / pack).mkdir(parents=True)
        record = {"port": 1}
        if db_packs is not None:
            db = tmp_path / "state.db"
            _make_grants_db(db, db_packs)
            record["state_db_path"] = str(db)
        else:
            record["state_db_path"] = str(tmp_path / "missing.db")
        _write_dev_json(workspace, record)
        return workspace

    def test_unqualified_grant_passes(self, isolated_auth_env, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path, ["alpha"], [""])
        result = _check_pack_oauth_grant(workspace, workspace)
        assert result.passed is True
        assert "unqualified" in result.detail

    def test_all_installed_packs_granted(self, isolated_auth_env, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path, ["alpha", "beta"], ["alpha", "beta"])
        result = _check_pack_oauth_grant(workspace, workspace)
        assert result.passed is True

    def test_ungranted_pack_gets_per_pack_remedy(self, isolated_auth_env, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path, ["alpha", "beta"], ["alpha"])
        result = _check_pack_oauth_grant(workspace, workspace)
        assert result.passed is False
        assert "--pack beta" in result.detail
        assert "--pack alpha" not in result.detail

    def test_missing_db_fails_and_is_not_created(self, isolated_auth_env, tmp_path: Path) -> None:
        workspace = self._workspace(tmp_path, ["alpha"], None)
        result = _check_pack_oauth_grant(workspace, workspace)
        assert result.passed is False
        assert "artalized pack grant --capability oauth_session" in result.detail
        assert not (tmp_path / "missing.db").exists()

    def test_only_packs_the_owner_trusts_need_no_grant(
        self, isolated_auth_env, tmp_path: Path
    ) -> None:
        workspace = self._workspace(tmp_path, [], None)
        (workspace / ".artalized" / "packs" / "mine").mkdir(parents=True)
        result = _check_pack_oauth_grant(workspace, workspace)
        assert result.passed is True


def _decline(path: Path) -> None:
    """A renewer that, like the CLI one, does nothing outside its own refresh buffer."""


_declining_cli_renewer = host_claude_session.HostSessionRenewer(
    _decline, host_claude_session.CLI_REFRESH_BUFFER_SECONDS
)


@pytest.fixture(autouse=True)
def renewal_calls(monkeypatch) -> list[Path]:
    """Replace the host CLI renewer so no test runs the real `claude`; a call extends the login."""
    calls: list[Path] = []

    def fake_renewer(path: Path) -> None:
        calls.append(path)
        path.write_text(json.dumps({"claudeAiOauth": {"expiresAt": (time.time() + 36000) * 1000}}))

    monkeypatch.setattr(host_claude_session, "renew_host_session", fake_renewer)
    return calls


class TestHostCredentialCheck:
    def test_dedicated_token_passes(self, isolated_auth_env, monkeypatch) -> None:
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
        assert _check_host_credential().passed is True

    def test_missing_credentials_fail_naming_path(self, isolated_auth_env) -> None:
        result = _check_host_credential()
        assert result.passed is False
        assert ".credentials.json" in result.detail
        assert "setup-token" in result.detail

    def test_unreadable_expiry_passes(self, isolated_auth_env) -> None:
        config_dir = isolated_auth_env / ".claude"
        config_dir.mkdir()
        (config_dir / ".credentials.json").write_text("{}")
        result = _check_host_credential()
        assert result.passed is True
        assert "no readable expiry" in result.detail

    def test_healthy_session_passes_without_renewal(
        self, isolated_auth_env, renewal_calls: list[Path]
    ) -> None:
        _write_credentials(isolated_auth_env, 36000)
        result = _check_host_credential()
        assert result.passed is True
        assert "min left" in result.detail
        assert renewal_calls == []

    def test_near_expiry_session_is_renewed(
        self, isolated_auth_env, renewal_calls: list[Path]
    ) -> None:
        _write_credentials(isolated_auth_env, 300)
        result = _check_host_credential()
        assert result.passed is True
        assert "renewed on the host" in result.detail
        assert len(renewal_calls) == 1

    def test_not_renewable_session_fails_with_remedy(self, isolated_auth_env, monkeypatch) -> None:
        _write_credentials(isolated_auth_env, 300)

        def failing_renewer(path: Path) -> None:
            raise host_claude_session.HostSessionNotRenewableError("login rejected")

        monkeypatch.setattr(host_claude_session, "renew_host_session", failing_renewer)
        result = _check_host_credential()
        assert result.passed is False
        assert "could not be renewed on the host" in result.detail
        assert "`claude`" in result.detail
        assert "claude setup-token" in result.detail
        assert "CLAUDE_CODE_OAUTH_TOKEN" in result.detail

    def test_renewer_failure_is_not_described_as_an_expiry(
        self, isolated_auth_env, monkeypatch
    ) -> None:
        _write_credentials(isolated_auth_env, 1080)

        def failing_renewer(path: Path) -> None:
            raise host_claude_session.HostSessionNotRenewableError("exited 1")

        monkeypatch.setattr(host_claude_session, "renew_host_session", failing_renewer)
        result = _check_host_credential()
        assert result.passed is False
        assert "exited 1" in result.detail
        assert "within 5 minutes" not in result.detail

    def test_unusable_lock_directory_is_reported_as_such(
        self, isolated_auth_env, monkeypatch
    ) -> None:
        _write_credentials(isolated_auth_env, 300)

        def unavailable(_: Path) -> Path:
            raise PermissionError("owned by another user")

        monkeypatch.setattr(host_claude_session, "host_renewal_lock_path", unavailable)
        result = _check_host_credential()
        assert result.passed is False
        assert "renewal lock" in result.detail

    def test_band_5_to_30_minutes_unrenewed_login_passes(
        self, isolated_auth_env, monkeypatch
    ) -> None:
        _write_credentials(isolated_auth_env, 1080)
        monkeypatch.setattr(host_claude_session, "renew_host_session", _declining_cli_renewer)
        result = _check_host_credential()
        assert result.passed is True
        assert "refreshes only within 5 minutes" in result.detail
        assert "not renewable" not in result.detail

    def test_login_within_cli_buffer_the_cli_did_not_refresh_fails(
        self, isolated_auth_env, monkeypatch
    ) -> None:
        _write_credentials(isolated_auth_env, 200)
        monkeypatch.setattr(host_claude_session, "renew_host_session", _declining_cli_renewer)
        result = _check_host_credential()
        assert result.passed is False
        assert "within 5 minutes of expiry" in result.detail

    def test_env_var_sets_the_renewal_window(
        self, isolated_auth_env, monkeypatch, renewal_calls: list[Path]
    ) -> None:
        _write_credentials(isolated_auth_env, 300)
        monkeypatch.setenv("ARTALIZED_OAUTH_MIN_REMAINING_SECONDS", "60")
        assert _check_host_credential().passed is True
        assert renewal_calls == []

        monkeypatch.setenv("ARTALIZED_OAUTH_MIN_REMAINING_SECONDS", "600")
        result = _check_host_credential()
        assert result.passed is True
        assert "renewed on the host" in result.detail
        assert len(renewal_calls) == 1

    def test_calls_the_shared_function(self, isolated_auth_env, monkeypatch) -> None:
        _write_credentials(isolated_auth_env, 36000)
        seen: list[Path] = []
        real = host_claude_session.ensure_host_session_fresh

        def spy(path: Path, **kwargs):
            seen.append(path)
            return real(path, **kwargs)

        monkeypatch.setattr(host_claude_session, "ensure_host_session_fresh", spy)
        _check_host_credential()
        assert seen == [host_claude_session.host_credentials_path()]


class TestGatesAreIndependent:
    @pytest.mark.asyncio
    async def test_one_closed_gate_fails_only_that_gate(
        self, isolated_auth_env, monkeypatch, tmp_path: Path
    ) -> None:
        from artalized_cli.commands.doctor import run_checks

        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        db = tmp_path / "state.db"
        _make_grants_db(db, [""])
        _write_dev_json(workspace, {"port": 1, "state_db_path": str(db)})
        monkeypatch.setenv("ARTALIZED_SANDBOX_OAUTH_SESSION", "granted")
        # credential gate closed: no credentials file and no dedicated token

        class _Client:
            status = None
            error_message = "x"

            async def connect(self, timeout: float = 1.0) -> None: ...

            async def disconnect(self) -> None: ...

        results = await run_checks(Config(server_url="ws://127.0.0.1:1"), _Client(), cwd=workspace)
        by_name = {result.name: result for result in results}
        assert by_name["auth-engine-oauth-session"].passed is True
        assert by_name["auth-pack-oauth-grant"].passed is True
        assert by_name["auth-host-credential"].passed is False


def _write_os_release(path: Path, identifier: str) -> Path:
    path.write_text(f"ID={identifier}\n", encoding="utf-8")
    return path


class TestCheckSandbox:
    def test_passes_when_the_sandbox_is_usable(self, monkeypatch, tmp_path: Path) -> None:
        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.sandbox_available",
            lambda *, refresh=False: True,
        )
        result = _check_sandbox(_write_os_release(tmp_path / "os-release", "ubuntu"))
        assert result.name == "sandbox"
        assert result.passed is True
        assert "bubblewrap" in result.detail and "user namespaces" in result.detail

    @pytest.mark.parametrize("real_memory", [True, False])
    def test_names_the_active_memory_limit_and_passes_with_either(
        self, monkeypatch, tmp_path: Path, real_memory: bool
    ) -> None:
        from artalized_cli.commands import doctor
        from artalized_pipeline.memory_limit_verdict import MemoryLimit

        verdict = MemoryLimit(real_memory, "running server, pid 41", "Do this.", configured=True)
        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.sandbox_available",
            lambda *, refresh=False: True,
        )
        monkeypatch.setattr(doctor, "check_memory_limit", lambda cwd: verdict)

        result = _check_sandbox(_write_os_release(tmp_path / "os-release", "ubuntu"))

        assert result.passed is True
        assert verdict.describe() in result.detail
        assert ("Do this." in result.detail) is not real_memory

    def test_fails_with_the_distribution_specific_command_and_the_recheck(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.sandbox_available",
            lambda *, refresh=False: False,
        )
        result = _check_sandbox(_write_os_release(tmp_path / "os-release", "ubuntu"))
        assert result.passed is False
        assert "sudo apt install bubblewrap" in result.detail
        assert "sudo dnf install bubblewrap" not in result.detail
        assert "artalized doctor" in result.detail

    def test_the_failure_detail_is_the_same_text_the_installer_prints(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        from artalized_pipeline.sandbox_prerequisite import prerequisite_hint

        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.sandbox_available",
            lambda *, refresh=False: False,
        )
        result = _check_sandbox(_write_os_release(tmp_path / "os-release", "fedora"))
        assert result.detail == prerequisite_hint("fedora")

    def test_report_indents_the_continuation_lines_of_a_multi_line_detail(self) -> None:
        from artalized_cli.commands.doctor import CheckResult

        report = _format_report([CheckResult("sandbox", False, "first line\nsecond line")])
        assert report == "FAIL: first line\n      second line"


class TestSandboxCheckInRunChecks:
    @pytest.mark.asyncio
    async def test_reports_right_after_the_port_match_with_no_server(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        from artalized_cli.commands.doctor import run_checks

        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.sandbox_available",
            lambda *, refresh=False: False,
        )
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)

        class _Client:
            status = None
            error_message = "refused"

            async def connect(self, timeout: float = 1.0) -> None: ...

            async def disconnect(self) -> None: ...

        results = await run_checks(Config(server_url="ws://127.0.0.1:1"), _Client(), cwd=workspace)
        names = [result.name for result in results]
        position = names.index("server-port-match")
        assert names[position + 1 : position + 3] == ["sandbox", "system-python"]
        assert next(result for result in results if result.name == "sandbox").passed is False


class TestSystemPython:
    @pytest.mark.parametrize("path", ["/usr/bin/python3", None])
    def test_the_check_passes_only_with_a_system_python(
        self, monkeypatch, path: str | None
    ) -> None:
        monkeypatch.setattr(
            "artalized_cli.commands.doctor.check_python_prerequisite",
            lambda *, os_release: PythonPrerequisite(path, "sudo apt install python3"),
        )
        result = _check_system_python()
        assert result.name == "system-python"
        assert result.passed is (path is not None)
        assert (path or "sudo apt install python3") in result.detail


_GIT_ENV = {"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def _git(path: Path, *args: str):
    import subprocess

    return subprocess.run(
        ["git", "-C", str(path), *args],
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, **_GIT_ENV},
    )


def _make_repo(path: Path) -> Path:
    path.mkdir(parents=True)
    _git(path, "init")
    return path


def _exclude_file(repo: Path) -> Path:
    resolved = Path(_git(repo, "rev-parse", "--git-path", "info/exclude").stdout.strip())
    return resolved if resolved.is_absolute() else repo / resolved


def _make_projects_db(tmp_path: Path, rows: list[tuple[str, Path, str | None]]) -> Path:
    """Write a state DB and a dev.json pointing at it; mode None builds the legacy schema."""
    db = tmp_path / "state.db"
    legacy = all(mode is None for _, _, mode in rows)
    conn = sqlite3.connect(db)
    mode_column = "" if legacy else ", ignore_mode TEXT NOT NULL DEFAULT 'tracked'"
    conn.execute(
        f"CREATE TABLE projects (id TEXT PRIMARY KEY, name TEXT, workspace_path TEXT{mode_column})"
    )
    for index, (name, path, mode) in enumerate(rows):
        if legacy:
            conn.execute("INSERT INTO projects VALUES (?, ?, ?)", (str(index), name, str(path)))
        else:
            conn.execute(
                "INSERT INTO projects VALUES (?, ?, ?, ?)", (str(index), name, str(path), mode)
            )
    conn.commit()
    conn.close()
    cwd = tmp_path / "cwd"
    cwd.mkdir(exist_ok=True)
    _write_dev_json(cwd, {"port": 1, "state_db_path": str(db)})
    return cwd


class TestProjectIgnoreModeCheck:
    def test_missing_entry_fails_naming_project_and_does_not_write(self, tmp_path: Path) -> None:
        repo = _make_repo(tmp_path / "anon")
        before = _exclude_file(repo).read_text()
        cwd = _make_projects_db(tmp_path, [("anon", repo, "local-exclude")])

        result = _check_project_ignore_mode(cwd)

        assert result.passed is False
        assert "anon" in result.detail and ".artalized/" in result.detail
        assert "artalized doctor --fix" in result.detail
        assert _exclude_file(repo).read_text() == before

    def test_fix_restores_entry_once_and_is_idempotent(self, tmp_path: Path) -> None:
        repo = _make_repo(tmp_path / "anon")
        exclude = _exclude_file(repo)
        exclude.write_text("# keep\n*.log\n")
        cwd = _make_projects_db(tmp_path, [("anon", repo, "local-exclude")])

        first = _check_project_ignore_mode(cwd, fix=True)
        second = _check_project_ignore_mode(cwd, fix=True)

        assert first.passed is True and "Restored" in first.detail
        assert second.passed is True
        lines = exclude.read_text().splitlines()
        assert lines.count(".artalized/") == 1
        assert "# keep" in lines and "*.log" in lines

    def test_tracked_project_is_never_read_or_written(self, tmp_path: Path) -> None:
        repo = _make_repo(tmp_path / "plain")
        exclude_before = _exclude_file(repo).read_text()
        cwd = _make_projects_db(tmp_path, [("plain", repo, "tracked")])

        result = _check_project_ignore_mode(cwd, fix=True)

        assert result.passed is True
        assert _exclude_file(repo).read_text() == exclude_before
        assert not (repo / ".gitignore").exists()

    def test_legacy_db_without_column_passes(self, tmp_path: Path) -> None:
        repo = _make_repo(tmp_path / "old")
        cwd = _make_projects_db(tmp_path, [("old", repo, None)])

        assert _check_project_ignore_mode(cwd, fix=True).passed is True
        assert ".artalized/" not in _exclude_file(repo).read_text()

    def test_worktree_project_repaired_in_resolved_file(self, tmp_path: Path) -> None:
        main = _make_repo(tmp_path / "main")
        _git(
            main,
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@e.com",
            "commit",
            "--allow-empty",
            "-m",
            "init",
        )
        worktree = tmp_path / "wt"
        _git(main, "worktree", "add", str(worktree), "-b", "wt-branch")
        cwd = _make_projects_db(tmp_path, [("wt", worktree, "local-exclude")])

        result = _check_project_ignore_mode(cwd, fix=True)

        assert result.passed is True
        assert ".artalized/" in _exclude_file(worktree).read_text().splitlines()

    def test_missing_workspace_fails_and_is_not_repaired(self, tmp_path: Path) -> None:
        cwd = _make_projects_db(tmp_path, [("gone", tmp_path / "nope", "local-exclude")])

        result = _check_project_ignore_mode(cwd, fix=True)

        assert result.passed is False
        assert "gone" in result.detail
