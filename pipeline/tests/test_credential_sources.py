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

"""Host credential sources and their provider-agnostic conveyance (REQ-SECURITY-015)."""

import os
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

from artalized_pipeline import credential_sources, node_capabilities
from artalized_pipeline.credential_sources import (
    CredentialSource,
    GitHubCliSource,
    Resolution,
    lookup_credential_source,
    register_credential_source,
    unregister_credential_source,
)
from artalized_pipeline.node_capabilities import CapabilityPolicy, NodeCapabilities, convey

SECRET = "ghp_stub_secret_value"
# What gh 2.46 prints both when signed out and when it cannot read the keyring.
GH_NO_TOKEN_MESSAGE = "no oauth token found for github.com"
SIGNED_IN_HOSTS = """\
github.com:
    git_protocol: ssh
    users:
        someone:
    user: someone
"""


def _stub_gh(directory: Path, *, exit_status: int, stdout: str = "", stderr: str = "") -> dict:
    """Write a stub ``gh`` first on a throwaway PATH and return the environ naming it."""
    directory.mkdir(parents=True, exist_ok=True)
    script = directory / "gh"
    script.write_text(
        f"#!/bin/sh\nprintf '%s' '{stdout}'\nprintf '%s' '{stderr}' >&2\nexit {exit_status}\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    return {"PATH": str(directory)}


@dataclass(frozen=True)
class _HostOutcome:
    """A resolver's answer as the conveyance code sees it."""

    value: str | None = None
    reason: str = ""

    def explanation(self) -> str:
        return self.reason


class _StubSource:
    credential_name = "OTHER_TOKEN"
    pack_capability = "other_session"
    host_command = "other"

    def resolve(self, environ: Mapping[str, str]) -> Resolution:
        return Resolution.resolved("other-value")


def _declaring(*names: str) -> NodeCapabilities:
    return NodeCapabilities(credentials=names)


def _allow(*names: str) -> CapabilityPolicy:
    return CapabilityPolicy(allowed_credentials=frozenset(names))


class TestGitHubCliSource:
    def test_registered_for_gh_token_with_github_session(self) -> None:
        source = lookup_credential_source("GH_TOKEN")

        assert isinstance(source, GitHubCliSource)
        assert source.pack_capability == "github_session"

    def test_resolves_the_token_from_the_signed_in_session(self, tmp_path: Path) -> None:
        environ = _stub_gh(tmp_path / "bin", exit_status=0, stdout=SECRET + "\n")

        resolution = GitHubCliSource().resolve(environ)

        assert resolution.value == SECRET

    def test_missing_gh_is_missing_tool(self, tmp_path: Path) -> None:
        resolution = GitHubCliSource().resolve({"PATH": str(tmp_path)})

        assert (resolution.value, resolution.cause) == (None, "missing_tool")

    def test_an_exported_token_does_not_answer_for_the_login(self, tmp_path: Path) -> None:
        environ = _stub_gh(tmp_path / "bin", exit_status=0)
        (tmp_path / "bin" / "gh").write_text(
            f'#!/bin/sh\nprintf "%s" "${{GH_TOKEN:-${{GITHUB_TOKEN:-{SECRET}}}}}"\n'
        )
        environ |= {"GITHUB_TOKEN": "exported", "GH_TOKEN": "exported"}

        assert GitHubCliSource().resolve(environ).value == SECRET

    @pytest.mark.parametrize("location", ["GH_CONFIG_DIR", "XDG_CONFIG_HOME", "HOME"])
    @pytest.mark.parametrize(
        ("hosts", "expected_cause"),
        [
            (None, "signed_out"),
            ("{}\n", "signed_out"),
            ("not: [valid", "signed_out"),
            (SIGNED_IN_HOSTS, "keyring_locked"),
        ],
    )
    def test_the_no_token_answer_is_told_apart_by_the_hosts_configuration(
        self, tmp_path: Path, location: str, hosts: str | None, expected_cause: str
    ) -> None:
        environ = _stub_gh(tmp_path / "bin", exit_status=1, stderr=GH_NO_TOKEN_MESSAGE)
        root = tmp_path / "configuration"
        environ[location] = str(root)
        directory = {
            "GH_CONFIG_DIR": root,
            "XDG_CONFIG_HOME": root / "gh",
            "HOME": root / ".config" / "gh",
        }[location]
        directory.mkdir(parents=True)
        if hosts is not None:
            (directory / "hosts.yml").write_text(hosts)

        resolution = GitHubCliSource().resolve(environ)

        assert (resolution.value, resolution.cause) == (None, expected_cause)

    def test_a_reported_keyring_error_is_keyring_locked(self, tmp_path: Path) -> None:
        environ = _stub_gh(
            tmp_path / "bin", exit_status=1, stderr="failed to unlock the secret service keyring"
        )

        resolution = GitHubCliSource().resolve(environ)

        assert (resolution.value, resolution.cause) == (None, "keyring_locked")

    def test_other_failure_names_only_the_exit_status(self, tmp_path: Path) -> None:
        environ = _stub_gh(tmp_path / "bin", exit_status=7, stderr=f"boom {SECRET}")

        resolution = GitHubCliSource().resolve(environ)

        assert resolution.cause == "unresolved"
        assert resolution.detail == "login could not be resolved (gh exit status 7)"
        assert SECRET not in resolution.detail


class TestConveyHostCredentials:
    def test_resolver_value_is_conveyed_when_environment_lacks_it(self) -> None:
        conveyed = convey(
            _declaring("GH_TOKEN"),
            _allow("GH_TOKEN"),
            {},
            {"GH_TOKEN": lambda: _HostOutcome("from-host")},
        )

        assert conveyed.credentials == {"GH_TOKEN": "from-host"}

    def test_environment_value_wins_without_consulting_the_resolver(self) -> None:
        def resolver() -> _HostOutcome:
            raise AssertionError("resolver must not be consulted")

        conveyed = convey(
            _declaring("GH_TOKEN"),
            _allow("GH_TOKEN"),
            {"GH_TOKEN": "from-env"},
            {"GH_TOKEN": resolver},
        )

        assert conveyed.credentials == {"GH_TOKEN": "from-env"}

    def test_policy_withheld_credential_is_never_resolved(self) -> None:
        def resolver() -> _HostOutcome:
            raise AssertionError("resolver must not be consulted")

        conveyed = convey(_declaring("GH_TOKEN"), _allow(), {}, {"GH_TOKEN": resolver})

        assert conveyed.credentials == {}
        assert conveyed.withheld == ("credential GH_TOKEN (withheld by operator policy)",)

    def test_refusal_becomes_a_withheld_entry_with_pack_cause_and_grant(self) -> None:
        refusal = _HostOutcome(
            reason="pack demo: gh is not signed in to github.com; "
            "artalized pack grant --capability github_session --pack demo"
        )

        conveyed = convey(
            _declaring("GH_TOKEN"), _allow("GH_TOKEN"), {}, {"GH_TOKEN": lambda: refusal}
        )

        assert conveyed.credentials == {}
        assert conveyed.withheld == (
            "credential GH_TOKEN (pack demo: gh is not signed in to github.com; "
            "artalized pack grant --capability github_session --pack demo)",
        )

    def test_no_resolver_keeps_the_unset_report(self) -> None:
        conveyed = convey(_declaring("GH_TOKEN"), _allow("GH_TOKEN"), {})

        assert conveyed.withheld == ("credential GH_TOKEN (unset in the engine environment)",)


class TestProviderAgnosticConveyance:
    @pytest.fixture
    def stub_registered(self):
        register_credential_source(_StubSource())
        yield
        unregister_credential_source("OTHER_TOKEN")

    def test_second_provider_is_conveyed_with_no_conveyance_change(
        self, stub_registered: None
    ) -> None:
        source: CredentialSource = lookup_credential_source("OTHER_TOKEN")
        resolvers = {source.credential_name: lambda: source.resolve({})}

        conveyed = convey(_declaring("OTHER_TOKEN"), _allow("OTHER_TOKEN"), {}, resolvers)

        assert conveyed.credentials == {"OTHER_TOKEN": "other-value"}

    def test_conveyance_module_names_no_provider_or_capability(self) -> None:
        source_text = Path(node_capabilities.__file__).read_text()

        assert "credential_sources" not in source_text
        assert "github_session" not in source_text
        assert "GitHubCliSource" not in source_text
        assert os.path.basename(credential_sources.__file__) == "credential_sources.py"
