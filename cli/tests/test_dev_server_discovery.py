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

"""Coverage for `.artalized/dev.json` dev-server discovery and its use by `load_config`.

The CLI used to read only the static per-user `~/.artalized/config.toml`, so a stale
entry there pointed it at a server that was not running while the Flutter UI — which
discovers `dev.json` — connected fine. These tests pin the discovery walk, its bound,
its tolerance of a broken `dev.json`, and its precedence over `config.toml`.
"""

import json
import socket
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_cli.config import (
    ENV_SERVER_URL,
    SERVER_URL_SOURCE_CONFIG_FILE,
    SERVER_URL_SOURCE_DEFAULT,
    SERVER_URL_SOURCE_DEV_JSON,
    SERVER_URL_SOURCE_ENV,
    SERVER_URL_SOURCE_REGISTERED_SERVICE,
    NoServerEndpointResolvedError,
    RemoteHostNotAllowedError,
    describe_server_url_source,
    load_config,
    validate_localhost_url,
)
from artalized_cli.dev_server_discovery import (
    discover_dev_server_url,
    discover_registered_service_url,
    find_workspace_root,
    is_loopback_port_listening,
    read_dev_server_port,
    resolve_registered_service,
)


def _make_workspace(root: Path) -> Path:
    """Create a directory that looks like a git checkout to the discovery walk."""
    root.mkdir(parents=True, exist_ok=True)
    (root / ".git").mkdir()
    (root / ".git" / "HEAD").touch()
    return root


def _write_dev_json(directory: Path, content: object) -> Path:
    """Write `<directory>/.artalized/dev.json`, taking raw text or a JSON value."""
    artalized = directory / ".artalized"
    artalized.mkdir(parents=True, exist_ok=True)
    path = artalized / "dev.json"
    path.write_text(content if isinstance(content, str) else json.dumps(content))
    return path


def _dev_config(port: int) -> dict:
    return {
        "port": port,
        "state_db_path": "/tmp/state.db",
        "workspace_path": "/tmp/workspace",
    }


class TestFindWorkspaceRoot:
    def test_finds_main_checkout_marker(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        nested = workspace / "cli" / "artalized_cli"
        nested.mkdir(parents=True)

        assert find_workspace_root(nested) == workspace

    def test_finds_linked_worktree_marker(self, tmp_path: Path) -> None:
        workspace = tmp_path / "worktree"
        workspace.mkdir()
        # A linked worktree records its marker as a file, not a directory.
        (workspace / ".git").write_text("gitdir: /elsewhere/.git/worktrees/wt\n")

        assert find_workspace_root(workspace) == workspace

    def test_returns_none_outside_any_checkout(self, tmp_path: Path) -> None:
        assert find_workspace_root(tmp_path) is None


class TestReadDevServerPort:
    def test_reads_port(self, tmp_path: Path) -> None:
        path = _write_dev_json(tmp_path, _dev_config(9111))

        assert read_dev_server_port(path) == 9111

    @pytest.mark.parametrize(
        "content",
        [
            "{not json at all",
            '["port", 9111]',
            '{"state_db_path": "/tmp/state.db"}',
            '{"port": "9111"}',
            '{"port": true}',
            '{"port": 0}',
            '{"port": 70000}',
        ],
        ids=[
            "malformed-json",
            "not-an-object",
            "missing-port",
            "port-not-an-int",
            "port-is-bool",
            "port-below-range",
            "port-above-range",
        ],
    )
    def test_unusable_content_yields_none(self, tmp_path: Path, content: str) -> None:
        path = _write_dev_json(tmp_path, content)

        assert read_dev_server_port(path) is None

    def test_unreadable_file_yields_none(self, tmp_path: Path) -> None:
        # A directory in place of the file is the portable stand-in for an
        # unreadable path: `read_text` raises OSError either way.
        path = tmp_path / ".artalized" / "dev.json"
        path.mkdir(parents=True)

        assert read_dev_server_port(path) is None


class TestDiscoverDevServerUrl:
    def test_discovers_from_the_invocation_directory(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9111))

        assert discover_dev_server_url(workspace) == "ws://127.0.0.1:9111"

    def test_walks_up_to_an_ancestor_within_the_workspace(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9222))
        nested = workspace / "cli" / "artalized_cli"
        nested.mkdir(parents=True)

        assert discover_dev_server_url(nested) == "ws://127.0.0.1:9222"

    def test_nearest_dev_json_wins(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9222))
        nested = workspace / "sub"
        nested.mkdir()
        _write_dev_json(nested, _dev_config(9333))

        assert discover_dev_server_url(nested) == "ws://127.0.0.1:9333"

    def test_walk_stops_at_the_workspace_root(self, tmp_path: Path) -> None:
        # The ancestor holds a dev.json but sits outside the workspace, so the
        # bounded walk must not reach it.
        _write_dev_json(tmp_path, _dev_config(9444))
        workspace = _make_workspace(tmp_path / "repo")

        assert discover_dev_server_url(workspace) is None

    def test_no_discovery_outside_a_workspace(self, tmp_path: Path) -> None:
        # Without a workspace root there is nothing to bound the walk, so
        # discovery declines rather than climbing towards $HOME.
        _write_dev_json(tmp_path, _dev_config(9555))
        nested = tmp_path / "sub"
        nested.mkdir()

        assert discover_dev_server_url(nested) is None

    def test_returns_none_when_no_dev_json_exists(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")

        assert discover_dev_server_url(workspace) is None

    def test_malformed_dev_json_is_skipped_for_a_readable_ancestor(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9666))
        nested = workspace / "sub"
        nested.mkdir()
        _write_dev_json(nested, "{ this is not json")

        assert discover_dev_server_url(nested) == "ws://127.0.0.1:9666"

    def test_malformed_dev_json_alone_does_not_raise(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, "{ this is not json")

        assert discover_dev_server_url(workspace) is None

    def test_discovered_url_passes_localhost_validation(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9777))

        url = discover_dev_server_url(workspace)

        assert url == validate_localhost_url(url)


class TestLoadConfigPrecedence:
    def test_dev_json_overrides_config_toml(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9111))
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://127.0.0.1:8765"\n')

        config = load_config(config_file, start=workspace)

        assert config.server_url == "ws://127.0.0.1:9111"

    def test_dev_json_overrides_the_hardcoded_default(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9222))

        config = load_config(tmp_path / "missing.toml", start=workspace)

        assert config.server_url == "ws://127.0.0.1:9222"

    def test_config_toml_is_the_fallback_without_dev_json(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')

        config = load_config(config_file, start=workspace)

        assert config.server_url == "ws://localhost:9999"

    def test_fails_fast_when_nothing_resolves(self, tmp_path: Path) -> None:
        # AC-004: no dev.json in the workspace, no config.toml, no override -- the CLI
        # must fail before contacting any server instead of dialling the hardcoded
        # default (a port nothing is listening on).
        workspace = _make_workspace(tmp_path / "repo")

        with pytest.raises(NoServerEndpointResolvedError) as excinfo:
            load_config(tmp_path / "missing.toml", start=workspace)

        assert excinfo.value.code == "no_server_endpoint"
        assert str(workspace) in str(excinfo.value)

    def test_session_token_still_comes_from_config_toml(self, tmp_path: Path) -> None:
        # Discovery replaces the URL only; the rest of the user config is untouched.
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9333))
        config_file = tmp_path / "config.toml"
        config_file.write_text('[auth]\nsession_token = "my-token"\n')

        config = load_config(config_file, start=workspace)

        assert config.server_url == "ws://127.0.0.1:9333"
        assert config.session_token == "my-token"

    def test_non_localhost_config_url_still_rejected(self, tmp_path: Path) -> None:
        # Discovery must not paper over a config the user has to fix.
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9444))
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://artalized.example.com:8765"\n')

        with pytest.raises(RemoteHostNotAllowedError):
            load_config(config_file, start=workspace)


class TestExplicitServerUrlOverride:
    """`ARTALIZED_SERVER_URL` outranks discovery, so an ambient dev.json is escapable.

    Discovery is authoritative over the static config because that config goes stale,
    but that left a user with two servers up -- or a deliberately pinned port -- no
    recourse but to delete or rename the repository's dev.json.
    """

    def test_override_beats_a_discovered_dev_json(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9111))
        monkeypatch.setenv(ENV_SERVER_URL, "ws://127.0.0.1:7000")

        config = load_config(tmp_path / "missing.toml", start=workspace)

        assert config.server_url == "ws://127.0.0.1:7000"
        assert config.server_url_source == SERVER_URL_SOURCE_ENV

    def test_override_beats_config_toml(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')
        monkeypatch.setenv(ENV_SERVER_URL, "ws://127.0.0.1:7001")

        config = load_config(config_file, start=workspace)

        assert config.server_url == "ws://127.0.0.1:7001"

    def test_blank_override_is_ignored(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # An exported-but-empty variable means "unset", not "connect nowhere".
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9112))
        monkeypatch.setenv(ENV_SERVER_URL, "   ")

        config = load_config(tmp_path / "missing.toml", start=workspace)

        assert config.server_url == "ws://127.0.0.1:9112"
        assert config.server_url_source == SERVER_URL_SOURCE_DEV_JSON

    def test_non_localhost_override_is_rejected(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The override raises precedence, never the localhost-only restriction.
        workspace = _make_workspace(tmp_path / "repo")
        monkeypatch.setenv(ENV_SERVER_URL, "ws://artalized.example.com:8765")

        with pytest.raises(RemoteHostNotAllowedError):
            load_config(tmp_path / "missing.toml", start=workspace)


class TestServerUrlSourceReporting:
    """The resolved layer is recorded so the CLI can say where it is connecting."""

    def test_dev_json_source(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9221))
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')

        config = load_config(config_file, start=workspace)

        assert config.server_url_source == SERVER_URL_SOURCE_DEV_JSON

    def test_config_file_source(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')

        config = load_config(config_file, start=workspace)

        assert config.server_url_source == SERVER_URL_SOURCE_CONFIG_FILE

    def test_no_source_when_no_config_file(self, tmp_path: Path) -> None:
        # AC-004: nothing resolves (no dev.json, no config.toml) -- this fails fast
        # rather than reporting a "default" source that was never actually dialled.
        workspace = _make_workspace(tmp_path / "repo")

        with pytest.raises(NoServerEndpointResolvedError):
            load_config(tmp_path / "missing.toml", start=workspace)

    def test_no_source_when_config_file_declares_no_url(self, tmp_path: Path) -> None:
        # A config.toml that only sets a token did not choose the URL, so it is not
        # a configured fallback either -- this fails fast the same as a missing file.
        workspace = _make_workspace(tmp_path / "repo")
        config_file = tmp_path / "config.toml"
        config_file.write_text('[auth]\nsession_token = "my-token"\n')

        with pytest.raises(NoServerEndpointResolvedError):
            load_config(config_file, start=workspace)

    @pytest.mark.parametrize(
        "source",
        [
            SERVER_URL_SOURCE_ENV,
            SERVER_URL_SOURCE_DEV_JSON,
            SERVER_URL_SOURCE_REGISTERED_SERVICE,
            SERVER_URL_SOURCE_CONFIG_FILE,
            SERVER_URL_SOURCE_DEFAULT,
        ],
    )
    def test_every_source_has_a_human_readable_label(self, source: str) -> None:
        label = describe_server_url_source(source)

        assert label and label != source


class TestDiscoverRegisteredServiceUrl:
    """REQ-PLATFORM-049 AC-003: the registered service's published per-user record."""

    def test_reads_port_from_the_record(self, tmp_path: Path) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765, "state_db_path": "/x"}))

        assert discover_registered_service_url(record) == "ws://127.0.0.1:8765"

    def test_returns_none_when_record_absent(self, tmp_path: Path) -> None:
        assert discover_registered_service_url(tmp_path / "missing.json") is None

    def test_returns_none_for_malformed_record(self, tmp_path: Path) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text("{ not json")

        assert discover_registered_service_url(record) is None

    def test_returns_none_when_port_missing(self, tmp_path: Path) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"state_db_path": "/x"}))

        assert discover_registered_service_url(record) is None


@pytest.fixture
def live_port() -> Iterator[int]:
    """A loopback port something is listening on."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        yield listener.getsockname()[1]


@pytest.fixture
def dead_port() -> int:
    """A loopback port nothing is listening on."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class TestStalePinnedEndpoint:
    """REQ-BUG-015: a pinned endpoint_port nothing answers on is stale, not authoritative."""

    def test_probe_sees_a_listener_and_a_dead_port(self, live_port: int, dead_port: int) -> None:
        assert is_loopback_port_listening(live_port) is True
        assert is_loopback_port_listening(dead_port) is False

    def test_live_endpoint_port_wins_over_port(
        self, tmp_path: Path, live_port: int, dead_port: int
    ) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text(
            json.dumps(
                {"port": dead_port, "endpoint_port": live_port, "pinned_workspace": "/work/space"}
            )
        )

        resolution = resolve_registered_service(record)

        assert resolution is not None
        assert resolution.url == f"ws://127.0.0.1:{live_port}"
        assert resolution.pinned_workspace == "/work/space"

    def test_dead_endpoint_port_falls_back_to_port_without_the_dead_pins_workspace(
        self, tmp_path: Path, live_port: int, dead_port: int
    ) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text(
            json.dumps(
                {"port": live_port, "endpoint_port": dead_port, "pinned_workspace": "/work/space"}
            )
        )

        resolution = resolve_registered_service(record)

        assert resolution is not None
        assert resolution.url == f"ws://127.0.0.1:{live_port}"
        assert resolution.pinned_workspace is None
        assert discover_registered_service_url(record) == f"ws://127.0.0.1:{live_port}"

    def test_dead_endpoint_port_without_a_port_keeps_the_endpoint_port(
        self, tmp_path: Path, dead_port: int
    ) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"endpoint_port": dead_port, "pinned_workspace": "/w"}))

        resolution = resolve_registered_service(record)

        assert resolution is not None
        assert resolution.url == f"ws://127.0.0.1:{dead_port}"
        assert resolution.pinned_workspace == "/w"

    def test_record_without_endpoint_port_resolves_port_and_never_probes(
        self, tmp_path: Path
    ) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765}))

        def fail_if_probed(port: int) -> bool:
            raise AssertionError(f"probed port {port}")

        resolution = resolve_registered_service(record, is_listening=fail_if_probed)

        assert resolution is not None
        assert resolution.url == "ws://127.0.0.1:8765"
        assert resolution.pinned_workspace is None

    def test_the_port_fallback_is_not_probed(self, tmp_path: Path, dead_port: int) -> None:
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765, "endpoint_port": dead_port}))
        probed: list[int] = []

        def never_listening(port: int) -> bool:
            probed.append(port)
            return False

        resolution = resolve_registered_service(record, is_listening=never_listening)

        assert resolution is not None
        assert resolution.url == "ws://127.0.0.1:8765"
        assert probed == [dead_port]


class TestRegisteredServiceAutomaticFallback:
    """AC-003: outside any project workspace, resolution falls back automatically to
    the registered service's per-user record -- no environment variable required."""

    def test_used_when_outside_any_workspace(self, tmp_path: Path) -> None:
        outside = tmp_path / "not-a-workspace"
        outside.mkdir()
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765}))

        config = load_config(
            tmp_path / "missing.toml",
            start=outside,
            registered_service_config_path=record,
        )

        assert config.server_url == "ws://127.0.0.1:8765"
        assert config.server_url_source == SERVER_URL_SOURCE_REGISTERED_SERVICE

    def test_used_when_workspace_has_no_dev_json(self, tmp_path: Path) -> None:
        # Inside a workspace, but no dev server is running there -- falls back to
        # the shared registered service rather than failing.
        workspace = _make_workspace(tmp_path / "repo")
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765}))

        config = load_config(
            tmp_path / "missing.toml",
            start=workspace,
            registered_service_config_path=record,
        )

        assert config.server_url == "ws://127.0.0.1:8765"
        assert config.server_url_source == SERVER_URL_SOURCE_REGISTERED_SERVICE

    def test_dev_json_still_wins_when_both_exist(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9333))
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765}))

        config = load_config(
            tmp_path / "missing.toml",
            start=workspace,
            registered_service_config_path=record,
        )

        assert config.server_url == "ws://127.0.0.1:9333"
        assert config.server_url_source == SERVER_URL_SOURCE_DEV_JSON

    def test_registered_service_outranks_config_toml(self, tmp_path: Path) -> None:
        # Same rationale as dev.json outranking config.toml: config.toml is
        # written once and never synced, so a stale entry there must not shadow
        # a registered service that is actually publishing an endpoint.
        workspace = _make_workspace(tmp_path / "repo")
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765}))

        config = load_config(config_file, start=workspace, registered_service_config_path=record)

        assert config.server_url == "ws://127.0.0.1:8765"
        assert config.server_url_source == SERVER_URL_SOURCE_REGISTERED_SERVICE

    def test_config_toml_is_the_fallback_without_a_registered_service(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')

        config = load_config(
            config_file,
            start=workspace,
            registered_service_config_path=tmp_path / "missing-record.json",
        )

        assert config.server_url == "ws://localhost:9999"
        assert config.server_url_source == SERVER_URL_SOURCE_CONFIG_FILE

    def test_still_fails_fast_when_nothing_resolves(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")

        with pytest.raises(NoServerEndpointResolvedError):
            load_config(
                tmp_path / "missing.toml",
                start=workspace,
                registered_service_config_path=tmp_path / "missing-record.json",
            )


class TestExplicitRegisteredOverride:
    """AC-004: `--registered` (force_registered) addresses the registered service
    even when a project workspace's own dev server is discoverable."""

    def test_skips_a_discoverable_dev_json(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9333))
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765}))

        config = load_config(
            tmp_path / "missing.toml",
            start=workspace,
            force_registered=True,
            registered_service_config_path=record,
        )

        assert config.server_url == "ws://127.0.0.1:8765"
        assert config.server_url_source == SERVER_URL_SOURCE_REGISTERED_SERVICE

    def test_environment_override_still_wins(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9333))
        monkeypatch.setenv(ENV_SERVER_URL, "ws://127.0.0.1:7000")
        record = tmp_path / "registered-service.json"
        record.write_text(json.dumps({"port": 8765}))

        config = load_config(
            tmp_path / "missing.toml",
            start=workspace,
            force_registered=True,
            registered_service_config_path=record,
        )

        assert config.server_url == "ws://127.0.0.1:7000"
        assert config.server_url_source == SERVER_URL_SOURCE_ENV

    def test_falls_through_when_no_registered_service_record(self, tmp_path: Path) -> None:
        # --registered was passed but no service is actually publishing a record --
        # falls through to config.toml rather than silently using the dev.json it
        # was told to skip.
        workspace = _make_workspace(tmp_path / "repo")
        _write_dev_json(workspace, _dev_config(9333))
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://localhost:9999"\n')

        config = load_config(
            config_file,
            start=workspace,
            force_registered=True,
            registered_service_config_path=tmp_path / "missing-record.json",
        )

        assert config.server_url == "ws://localhost:9999"
        assert config.server_url_source == SERVER_URL_SOURCE_CONFIG_FILE


class TestNoServerEndpointResolved:
    """AC-004: a diagnostic naming the searched workspace and how to start a server."""

    def test_names_the_workspace_root_when_inside_one(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")

        with pytest.raises(NoServerEndpointResolvedError) as excinfo:
            load_config(tmp_path / "missing.toml", start=workspace)

        assert excinfo.value.code == "no_server_endpoint"
        assert excinfo.value.location == str(workspace)
        assert str(workspace) in str(excinfo.value)

    def test_names_a_nested_directory_within_the_workspace(self, tmp_path: Path) -> None:
        # The searched location is the git workspace root, not the (possibly nested)
        # invocation directory, so the diagnostic points at where a `dev.json` would
        # actually have to live to be found.
        workspace = _make_workspace(tmp_path / "repo")
        nested = workspace / "cli"
        nested.mkdir()

        with pytest.raises(NoServerEndpointResolvedError) as excinfo:
            load_config(tmp_path / "missing.toml", start=nested)

        assert excinfo.value.location == str(workspace)

    def test_message_names_how_to_start_a_server(self, tmp_path: Path) -> None:
        workspace = _make_workspace(tmp_path / "repo")

        with pytest.raises(NoServerEndpointResolvedError) as excinfo:
            load_config(tmp_path / "missing.toml", start=workspace)

        message = str(excinfo.value)
        assert "`artalized-server`" in message
        assert "start-server.sh" in message
        assert "artalized doctor" in message
        assert ENV_SERVER_URL in message
        assert "config.toml" in message

    def test_outside_any_workspace_names_the_invocation_directory(self, tmp_path: Path) -> None:
        # No `.git` anywhere up the chain: there is no workspace root to name, so the
        # diagnostic falls back to the directory that was actually searched from.
        outside = tmp_path / "not-a-workspace"
        outside.mkdir()

        with pytest.raises(NoServerEndpointResolvedError) as excinfo:
            load_config(tmp_path / "missing.toml", start=outside)

        assert excinfo.value.location == str(outside)

    def test_is_raised_before_any_config_file_is_written(self, tmp_path: Path) -> None:
        # A config.toml present but declaring nothing does not count as a fallback --
        # regression lock for the "no configured fallback applies" half of AC-004.
        workspace = _make_workspace(tmp_path / "repo")
        config_file = tmp_path / "config.toml"
        config_file.write_text("\n")

        with pytest.raises(NoServerEndpointResolvedError):
            load_config(config_file, start=workspace)
