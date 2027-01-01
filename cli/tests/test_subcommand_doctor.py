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

"""End-to-end coverage for the ``artalized doctor`` one-shot subcommand (REQ-FEATURE-002).

Covers the full report (all four PASS/FAIL lines) and the AC-005 exit-code
aggregation. The unreachable-server path uses a real ``ServerClient`` against an
unused port, mirroring ``TestConnectionFailure`` in ``test_subcommand_server.py``,
since ``FakeServerClient`` always reports CONNECTED.
"""

import argparse
import io
import json
import sqlite3
from collections.abc import Callable
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.client import ServerClient
from artalized_cli.commands import EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import doctor as doctor_command
from artalized_cli.config import Config
from artalized_cli.service import ServiceStatus
from artalized_pipeline.memory_limit_verdict import MemoryLimit
from tests.fakes import FakeServerClient


@pytest.fixture(autouse=True)
def _usable_sandbox(monkeypatch) -> None:
    """The report must not depend on whether the host has bubblewrap; the `sandbox` check has
    its own coverage in test_doctor.py."""
    monkeypatch.setattr(
        "artalized_pipeline.sandbox_prerequisite.sandbox_available", lambda *, refresh=False: True
    )
    monkeypatch.setattr(
        doctor_command,
        "check_memory_limit",
        lambda cwd: MemoryLimit(True, "a stand-in", "", configured=False),
    )


def _verdict_lines(output: str) -> list[str]:
    """The first line of each check; a check may add detail on the lines after it."""
    return [line for line in output.splitlines() if line.startswith(("PASS:", "FAIL:"))]


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(client) -> Callable[[Config], object]:
    def _factory(_config: Config) -> object:
        return client

    return _factory


def _write_valid_workspace(root: Path, *, declared_packs: list[str] | None = None) -> None:
    artalized_dir = root / ".artalized"
    artalized_dir.mkdir(parents=True)
    (artalized_dir / "VERSION").write_text(f"{doctor_command._running_artalized_version()}\n")
    if declared_packs is not None:
        (artalized_dir / "dependencies.json").write_text(json.dumps({"packs": declared_packs}))
        for name in declared_packs:
            (root / "packs" / name).mkdir(parents=True)
            (artalized_dir / "packs" / name).mkdir(parents=True)
            (artalized_dir / "packs" / name / "manifest.json").write_text(
                json.dumps({"name": name})
            )


def _make_authentication_ready(monkeypatch, tmp_path: Path) -> None:
    """Open all three agent-auth gates against an isolated HOME (never the real ~/.claude)."""
    home = tmp_path / "isolated-home"
    (home / ".artalized").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home / ".claude"))
    monkeypatch.setenv("ARTALIZED_SANDBOX_OAUTH_SESSION", "granted")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "token")
    conn = sqlite3.connect(home / ".artalized" / "state.db")
    conn.execute(
        "CREATE TABLE pack_capability_grants (pack TEXT NOT NULL DEFAULT '', "
        "capability TEXT NOT NULL, granted_at TEXT NOT NULL, PRIMARY KEY (pack, capability))"
    )
    conn.execute("INSERT INTO pack_capability_grants VALUES ('', 'oauth_session', 'now')")
    conn.commit()
    conn.close()


class _NoRegisteredService:
    """Keeps these tests off the machine's real service manager (REQ-PLATFORM-078)."""

    def status(self) -> ServiceStatus:
        return ServiceStatus(installed=False, running=False, detail="Not installed.")


def _run(
    client,
    *,
    cwd: Path,
    server_url: str = "ws://127.0.0.1:65535",
) -> tuple[int, str, str]:
    args = _parse_argv(["doctor"])
    stdout = io.StringIO()
    stderr = io.StringIO()
    # The assistant-skill check (REQ-CLI-032) reads the live catalog; a server that
    # lists no pipeline makes the cwd not a registered project, so the check is skipped.
    if "list_pipelines" not in client._script:
        client.set_handler(
            "list_pipelines", lambda _message: {"type": "pipelines_list", "pipelines": []}
        )
    rc = doctor_command.run(
        args,
        Config(server_url=server_url),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
        cwd=cwd,
        service_manager_factory=_NoRegisteredService,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


class TestDoctorAllChecksPass:
    def test_exits_ok_and_reports_pass_for_every_check(self, tmp_path: Path, monkeypatch) -> None:
        _make_authentication_ready(monkeypatch, tmp_path)
        # The isolated HOME sits inside this test's workspace (the workspace is
        # tmp_path itself), so the default personal source would lie inside the
        # workspace -- a refusal doctor rightly reports. Name a source outside it.
        monkeypatch.setenv(
            "ARTALIZED_PERSONAL_PACK_SOURCE", str(tmp_path.parent / "no-personal-packs")
        )
        _write_valid_workspace(tmp_path, declared_packs=["git-ops"])
        client = FakeServerClient()

        rc, out, err = _run(client, cwd=tmp_path, server_url="ws://127.0.0.1:8765")

        assert rc == EXIT_OK
        assert err == ""
        verdicts = _verdict_lines(out)
        assert len(verdicts) == 18
        assert all(line.startswith("PASS:") for line in verdicts)
        assert "Server reachable" in out
        assert "nothing to compare" in out
        assert "Extension sandbox is usable" in out
        assert "Steps written in Python run on" in out
        assert "deployment is valid" in out
        assert "All declared packs resolve" in out
        assert "Pack 'reference' requires node.group" in out
        assert "Platform pack source resolved" in out
        assert "Personal pack source" in out
        assert "No personal pack is shadowed" in out
        assert "Engine-wide sandbox OAuth session is granted" in out
        assert "No installed pack needs the oauth_session grant" in out
        assert "CLAUDE_CODE_OAUTH_TOKEN is set" in out


class TestDoctorReportsEachFailureIndependently:
    def test_missing_deployment_and_missing_packs_both_reported(self, tmp_path: Path) -> None:
        # No .artalized/ at all: deployment is `missing`, and the packs check has
        # nothing to read (read_declared_packs sees no dependencies.json — PASS,
        # trivially nothing declared). This asserts the two checks are independent:
        # a FAIL on deployment does not suppress or short-circuit the packs check.
        client = FakeServerClient()

        rc, out, err = _run(client, cwd=tmp_path, server_url="ws://127.0.0.1:8765")

        assert rc == EXIT_RUNTIME
        lines = _verdict_lines(out)
        assert len(lines) == 18
        assert lines[0].startswith("PASS:")  # server reachable (fake client)
        assert "deployment state: missing" in out
        assert "No packs declared" in out  # AC-004 still evaluated independently

    def test_missing_declared_pack_fails_with_remediation_command(self, tmp_path: Path) -> None:
        # Only an origin-bearing declaration can be missing: a bare name is a
        # first-party pack that resolves from the platform (REQ-PLATFORM-031).
        _write_valid_workspace(tmp_path)
        artalized_dir = tmp_path / ".artalized"
        (artalized_dir / "dependencies.json").write_text(
            json.dumps(
                {
                    "packs": [
                        {
                            "name": "branch-ops",
                            "origin": "https://packs.example.com/branch-ops.tar.gz",
                            "sha256": "a" * 64,
                        }
                    ]
                }
            )
        )
        client = FakeServerClient()

        rc, out, err = _run(client, cwd=tmp_path, server_url="ws://127.0.0.1:8765")

        assert rc == EXIT_RUNTIME
        assert "FAIL: Missing packs: branch-ops" in out
        assert f"artalized-engine install-packs {tmp_path} --packs branch-ops" in out


class TestDoctorServerUnreachable:
    def test_run_against_unreachable_server_fails_naming_port_and_source(
        self, tmp_path: Path
    ) -> None:
        _write_valid_workspace(tmp_path)

        def _factory(_config: Config) -> ServerClient:
            return ServerClient(url="ws://127.0.0.1:65534")

        args = _parse_argv(["doctor"])
        stdout = io.StringIO()
        stderr = io.StringIO()

        rc = doctor_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65534"),
            client_factory=_factory,
            stdout=stdout,
            stderr=stderr,
            cwd=tmp_path,
        )

        assert rc == EXIT_RUNTIME
        out = stdout.getvalue()
        assert "FAIL: Server not reachable: tried port 65534" in out
        assert "source:" in out


class TestDoctorArgParserWiring:
    def test_doctor_is_registered_as_top_level_subcommand(self) -> None:
        parser = build_arg_parser()
        help_text = parser.format_help()
        assert "doctor" in help_text

    def test_doctor_takes_no_extra_arguments(self) -> None:
        # No --json flag: explicitly out of scope per spec Notes "Output format".
        args = _parse_argv(["doctor"])
        assert args.command == "doctor"
        assert not hasattr(args, "json")

    def test_doctor_accepts_fix_flag_and_defaults_off(self) -> None:
        assert _parse_argv(["doctor", "--fix"]).fix is True
        assert _parse_argv(["doctor"]).fix is False

    def test_doctor_accepts_artalized_root(self) -> None:
        args = _parse_argv(["doctor", "--artalized-root", "/x"])
        assert args.artalized_root == Path("/x")

    def test_artalized_root_defaults_to_none(self) -> None:
        assert _parse_argv(["doctor"]).artalized_root is None


class TestDoctorPersonalPackSource:
    """REQ-PACK-022: doctor names the personal source and reports shadowing with both paths."""

    def test_a_project_install_shadowing_a_personal_pack_is_reported_naming_both_locations(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        _make_authentication_ready(monkeypatch, tmp_path)
        personal_source = tmp_path / "personal-packs"
        (personal_source / "commit-style").mkdir(parents=True)
        (personal_source / "commit-style" / "manifest.json").write_text(
            json.dumps({"name": "commit-style"})
        )
        monkeypatch.setenv("ARTALIZED_PERSONAL_PACK_SOURCE", str(personal_source))
        workspace = tmp_path / "project"
        _write_valid_workspace(workspace)
        own_pack = workspace / ".artalized" / "packs-fetched" / "commit-style"
        own_pack.mkdir(parents=True)
        (own_pack / "manifest.json").write_text(json.dumps({"name": "commit-style"}))

        rc, out, _err = _run(FakeServerClient(), cwd=workspace, server_url="ws://127.0.0.1:8765")

        shadow_line = next(line for line in out.splitlines() if "Shadowed personal pack" in line)
        assert str(own_pack) in shadow_line
        assert str(personal_source / "commit-style") in shadow_line
        assert f"Personal pack source {personal_source}" in out
        assert "ARTALIZED_PERSONAL_PACK_SOURCE" in out
        assert rc in (EXIT_OK, EXIT_RUNTIME)

    def test_the_server_json_value_applies_when_the_environment_names_none(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        _make_authentication_ready(monkeypatch, tmp_path)
        monkeypatch.delenv("ARTALIZED_PERSONAL_PACK_SOURCE", raising=False)
        configured = tmp_path / "configured-packs"
        configured.mkdir()
        workspace = tmp_path / "project"
        _write_valid_workspace(workspace)
        (workspace / ".artalized" / "server.json").write_text(
            json.dumps({"personal_pack_source": str(configured)})
        )

        _rc, out, _err = _run(FakeServerClient(), cwd=workspace, server_url="ws://127.0.0.1:8765")

        assert f"Personal pack source {configured}" in out
        assert "'personal_pack_source' in" in out

    def test_a_source_inside_the_workspace_fails_the_check(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        _make_authentication_ready(monkeypatch, tmp_path)
        workspace = tmp_path / "project"
        _write_valid_workspace(workspace)
        inside = workspace / "my-packs"
        inside.mkdir()
        monkeypatch.setenv("ARTALIZED_PERSONAL_PACK_SOURCE", str(inside))

        rc, out, _err = _run(FakeServerClient(), cwd=workspace, server_url="ws://127.0.0.1:8765")

        assert rc == EXIT_RUNTIME
        failing = [
            line for line in out.splitlines() if line.startswith("FAIL:") and "inside" in line
        ]
        assert failing and str(inside) in failing[0] and str(workspace) in failing[0]

    def test_a_personal_pack_without_a_manifest_is_reported(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        _make_authentication_ready(monkeypatch, tmp_path)
        source = tmp_path / "personal-packs"
        (source / "broken").mkdir(parents=True)
        monkeypatch.setenv("ARTALIZED_PERSONAL_PACK_SOURCE", str(source))
        workspace = tmp_path / "project"
        _write_valid_workspace(workspace)

        rc, out, _err = _run(FakeServerClient(), cwd=workspace, server_url="ws://127.0.0.1:8765")

        assert rc == EXIT_RUNTIME
        assert any(
            line.startswith("FAIL:") and "no readable manifest.json in broken" in line
            for line in out.splitlines()
        )
