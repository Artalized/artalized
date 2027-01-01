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

import json
import socket
from datetime import UTC, datetime
from pathlib import Path

import pytest

from artalized_pipeline.server_discovery import find_workspace_root
from artalized_server.dev_config import (
    _FALLBACK_PORT,
    _FALLBACK_STATE_DB,
    _FALLBACK_WORKSPACE,
    SANDBOX_MODE_DISABLED,
    SANDBOX_MODE_ENFORCED,
    SANDBOX_MODE_ENV_VAR,
    SANDBOX_MODES,
    SERVER_LOG_ENV_VAR,
    DevConfigError,
    _workspace_key,
    find_artalized_dir,
    publish_pinned_endpoint,
    read_dev_config,
    record_server_runtime,
    resolve_dev_config,
    resolve_log_path,
    write_dev_config,
)
from artalized_server.server_config import server_config_location

_HOST = "127.0.0.1"


# ---------------------------------------------------------------------------
# find_artalized_dir
# ---------------------------------------------------------------------------


class TestFindArtializedDir:
    def test_finds_in_cwd(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        assert find_artalized_dir(tmp_path) == tmp_path

    def test_finds_in_parent(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        subdir = tmp_path / "a" / "b"
        subdir.mkdir(parents=True)
        assert find_artalized_dir(subdir) == tmp_path

    def test_finds_nearest_ancestor(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        inner = tmp_path / "sub"
        inner.mkdir()
        (inner / ".artalized").mkdir()
        # Should return the nearest one (inner), not the outer one.
        assert find_artalized_dir(inner) == inner

    def test_returns_none_when_absent(self, tmp_path: Path) -> None:
        # tmp_path has no .artalized/ in its own hierarchy within the temp dir.
        # We create a deep nested path with no .artalized/ anywhere.
        deep = tmp_path / "a" / "b" / "c"
        deep.mkdir(parents=True)
        result = find_artalized_dir(deep)
        # The result must either be None or point somewhere outside tmp_path
        # (e.g. if the test runner's own tree has .artalized/).
        # We assert it does NOT point inside tmp_path since there is none there.
        assert result is None or not str(result).startswith(str(tmp_path))

    def test_ignores_artalized_file_not_dir(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").write_text("not a dir")
        subdir = tmp_path / "sub"
        subdir.mkdir()
        result = find_artalized_dir(subdir)
        assert result is None or result != tmp_path

    def test_bounded_walk_stops_at_workspace_root(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        subdir = tmp_path / "sub"
        subdir.mkdir()
        assert find_artalized_dir(subdir, workspace_root=tmp_path) == tmp_path

    def test_bounded_walk_does_not_cross_workspace(self, tmp_path: Path) -> None:
        outer = tmp_path / "outer"
        outer.mkdir()
        (outer / ".artalized").mkdir()
        workspace = outer / "project"
        workspace.mkdir()
        subdir = workspace / "sub"
        subdir.mkdir()
        # .artalized/ exists only at outer, which is above workspace_root=workspace
        result = find_artalized_dir(subdir, workspace_root=workspace)
        assert result is None

    def test_bounded_walk_finds_within_workspace(self, tmp_path: Path) -> None:
        # .artalized/ is between start and workspace_root — should be found
        mid = tmp_path / "mid"
        mid.mkdir()
        (mid / ".artalized").mkdir()
        deep = mid / "deep"
        deep.mkdir()
        assert find_artalized_dir(deep, workspace_root=tmp_path) == mid


# ---------------------------------------------------------------------------
# find_workspace_root
# ---------------------------------------------------------------------------


class TestFindWorkspaceRoot:
    def test_finds_git_directory(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        assert find_workspace_root(tmp_path) == tmp_path

    def test_finds_git_file(self, tmp_path: Path) -> None:
        (tmp_path / ".git").write_text("gitdir: ../../.git/worktrees/test")
        assert find_workspace_root(tmp_path) == tmp_path

    def test_finds_in_ancestor(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        subdir = tmp_path / "a" / "b"
        subdir.mkdir(parents=True)
        assert find_workspace_root(subdir) == tmp_path

    def test_passes_over_a_git_folder_that_is_no_repository(self, tmp_path: Path) -> None:
        # Left in a home directory by another tool, it made the registered service use the wrong state.
        repository = tmp_path / "repository"
        (repository / ".git").mkdir(parents=True)
        (repository / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
        inner = repository / "folder"
        (inner / ".git").mkdir(parents=True)
        (inner / ".git" / "some-tool-identity").write_text("x")
        assert find_workspace_root(inner) == repository

    def test_returns_none_when_absent(self, tmp_path: Path) -> None:
        deep = tmp_path / "a" / "b" / "c"
        deep.mkdir(parents=True)
        result = find_workspace_root(deep)
        assert result is None or not str(result).startswith(str(tmp_path))

    def test_stops_at_nearest_git_ancestor(self, tmp_path: Path) -> None:
        outer = tmp_path / "outer"
        outer.mkdir()
        (outer / ".git").mkdir()
        (outer / ".git" / "HEAD").touch()
        inner = outer / "project"
        inner.mkdir()
        (inner / ".git").write_text("gitdir: ../../../.git/worktrees/project")
        subdir = inner / "sub"
        subdir.mkdir()
        # Should find the nearest (inner), not the outer
        assert find_workspace_root(subdir) == inner


# ---------------------------------------------------------------------------
# _workspace_key
# ---------------------------------------------------------------------------


class TestWorkspaceKey:
    def test_contains_basename(self, tmp_path: Path) -> None:
        key = _workspace_key(tmp_path)
        assert tmp_path.name in key

    def test_different_paths_different_keys(self, tmp_path: Path) -> None:
        a = tmp_path / "project-a"
        b = tmp_path / "project-b"
        a.mkdir()
        b.mkdir()
        assert _workspace_key(a) != _workspace_key(b)

    def test_same_name_different_location_different_keys(self, tmp_path: Path) -> None:
        loc1 = tmp_path / "x" / "myproject"
        loc2 = tmp_path / "y" / "myproject"
        loc1.mkdir(parents=True)
        loc2.mkdir(parents=True)
        assert _workspace_key(loc1) != _workspace_key(loc2)


# ---------------------------------------------------------------------------
# read_dev_config / write_dev_config
# ---------------------------------------------------------------------------


class TestReadWriteDevConfig:
    def test_roundtrip(self, tmp_path: Path) -> None:
        path = tmp_path / "dev.json"
        write_dev_config(path, 12345, Path("/db/state.db"), Path("/ws"))
        data = read_dev_config(path)
        assert data["port"] == 12345
        assert data["state_db_path"] == "/db/state.db"
        assert data["workspace_path"] == "/ws"

    def test_read_missing_raises(self, tmp_path: Path) -> None:
        with pytest.raises(DevConfigError, match="Cannot read"):
            read_dev_config(tmp_path / "nonexistent.json")

    def test_read_invalid_json_raises(self, tmp_path: Path) -> None:
        path = tmp_path / "dev.json"
        path.write_text("not json {{{")
        with pytest.raises(DevConfigError, match="not valid JSON"):
            read_dev_config(path)

    def test_read_missing_field_raises(self, tmp_path: Path) -> None:
        path = tmp_path / "dev.json"
        path.write_text(json.dumps({"port": 1234}))
        with pytest.raises(DevConfigError, match="missing required field"):
            read_dev_config(path)


# ---------------------------------------------------------------------------
# resolve_dev_config — fallback (no .artalized/ found)
# ---------------------------------------------------------------------------


class TestResolveDevConfigFallback:
    """REQ-PLATFORM-049: the anchorless branch now resolves via the per-user
    registered-service config instead of a hardcoded, unpublished fallback.
    Every test pins ``registered_service_config_path`` into ``tmp_path`` so the
    real ``~/.artalized/registered-service.json`` is never touched.
    """

    def test_uses_fallback_defaults(self, tmp_path: Path) -> None:
        registered_path = tmp_path / "registered-service.json"
        config = resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=None,
            cli_db=None,
            registered_service_config_path=registered_path,
        )
        assert config.port == _FALLBACK_PORT
        assert config.state_db_path == _FALLBACK_STATE_DB
        assert config.workspace_path == _FALLBACK_WORKSPACE
        assert config.config_path == registered_path
        assert config.pre_bound_socket is None

    def test_cli_port_overrides_fallback(self, tmp_path: Path) -> None:
        registered_path = tmp_path / "registered-service.json"
        config = resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=9999,
            cli_db=None,
            registered_service_config_path=registered_path,
        )
        assert config.port == 9999
        assert config.pre_bound_socket is None

    def test_cli_db_overrides_fallback(self, tmp_path: Path) -> None:
        alt_db = Path("/tmp/alt.db")
        registered_path = tmp_path / "registered-service.json"
        config = resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=None,
            cli_db=alt_db,
            registered_service_config_path=registered_path,
        )
        assert config.state_db_path == alt_db

    def test_first_start_publishes_defaults(self, tmp_path: Path) -> None:
        """AC-003: the resolved defaults are written so a client outside any
        project workspace has a per-user record to discover."""
        registered_path = tmp_path / "registered-service.json"
        resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=None,
            cli_db=None,
            registered_service_config_path=registered_path,
        )
        assert registered_path.exists()
        data = json.loads(registered_path.read_text())
        assert data["port"] == _FALLBACK_PORT
        assert data["state_db_path"] == str(_FALLBACK_STATE_DB)

    def test_cli_override_is_not_published(self, tmp_path: Path) -> None:
        """CLI --port/--db are transient (OQ-005 semantics): the published record
        still reflects the file-or-default baseline, not this run's override."""
        registered_path = tmp_path / "registered-service.json"
        resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=9999,
            cli_db=None,
            registered_service_config_path=registered_path,
        )
        data = json.loads(registered_path.read_text())
        assert data["port"] == _FALLBACK_PORT

    def test_second_start_reads_persisted_port(self, tmp_path: Path) -> None:
        """AC-002: the endpoint is stable across restarts."""
        registered_path = tmp_path / "registered-service.json"
        registered_path.parent.mkdir(parents=True, exist_ok=True)
        registered_path.write_text(json.dumps({"port": 9555}))
        config = resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=None,
            cli_db=None,
            registered_service_config_path=registered_path,
        )
        assert config.port == 9555

    def test_operator_configures_endpoint_and_state_db(self, tmp_path: Path) -> None:
        """AC-001: an operator-authored file is read regardless of the directory
        the service runs from, and is never modified by the resolver."""
        registered_path = tmp_path / "registered-service.json"
        custom_db = tmp_path / "custom-state.db"
        registered_path.parent.mkdir(parents=True, exist_ok=True)
        registered_path.write_text(json.dumps({"port": 9600, "state_db_path": str(custom_db)}))
        unrelated_cwd = tmp_path / "some" / "unrelated" / "dir"
        unrelated_cwd.mkdir(parents=True)

        config = resolve_dev_config(
            cwd=unrelated_cwd,
            host=_HOST,
            cli_port=None,
            cli_db=None,
            registered_service_config_path=registered_path,
        )

        assert config.port == 9600
        assert config.state_db_path == custom_db
        assert json.loads(registered_path.read_text()) == {
            "port": 9600,
            "state_db_path": str(custom_db),
        }

    def test_unreadable_config_stops_startup(self, tmp_path: Path) -> None:
        """AC-005: an unusable per-user config file fails fast, naming the file."""
        registered_path = tmp_path / "registered-service.json"
        registered_path.parent.mkdir(parents=True, exist_ok=True)
        registered_path.write_text("{ this is not json")

        with pytest.raises(DevConfigError) as excinfo:
            resolve_dev_config(
                cwd=tmp_path,
                host=_HOST,
                cli_port=None,
                cli_db=None,
                registered_service_config_path=registered_path,
            )
        assert str(registered_path) in str(excinfo.value)

    def test_unknown_key_stops_startup_naming_the_setting(self, tmp_path: Path) -> None:
        """AC-005: names the offending setting, not just the file."""
        registered_path = tmp_path / "registered-service.json"
        registered_path.parent.mkdir(parents=True, exist_ok=True)
        registered_path.write_text(json.dumps({"port": 9600, "bogus_field": "x"}))

        with pytest.raises(DevConfigError) as excinfo:
            resolve_dev_config(
                cwd=tmp_path,
                host=_HOST,
                cli_port=None,
                cli_db=None,
                registered_service_config_path=registered_path,
            )
        message = str(excinfo.value)
        assert str(registered_path) in message
        assert "bogus_field" in message

    def test_server_recorded_runtime_keys_are_accepted_on_the_next_start(
        self, tmp_path: Path
    ) -> None:
        """The server writes its own identity into this file; it must re-read it."""
        registered_path = tmp_path / "registered-service.json"
        registered_path.write_text(
            json.dumps(
                {
                    "port": 9600,
                    "server_version": "1.0.0",
                    "server_pid": 42,
                    "server_started_at": "2026-01-01T00:00:00",
                    "server_install_path": "/opt/artalized",
                }
            )
        )

        config = resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=None,
            cli_db=None,
            registered_service_config_path=registered_path,
        )

        assert config.port == 9600

    def test_wrong_typed_port_stops_startup(self, tmp_path: Path) -> None:
        registered_path = tmp_path / "registered-service.json"
        registered_path.parent.mkdir(parents=True, exist_ok=True)
        registered_path.write_text(json.dumps({"port": "not-an-int"}))

        with pytest.raises(DevConfigError) as excinfo:
            resolve_dev_config(
                cwd=tmp_path,
                host=_HOST,
                cli_port=None,
                cli_db=None,
                registered_service_config_path=registered_path,
            )
        assert "port" in str(excinfo.value)

    def test_out_of_range_port_stops_startup_naming_the_setting(self, tmp_path: Path) -> None:
        """bug-001/AC-005: an out-of-range port fails fast with the standard
        diagnostic naming the file and setting, instead of resolving cleanly and
        crashing later with an unhandled OverflowError from socket.bind()."""
        registered_path = tmp_path / "registered-service.json"
        registered_path.parent.mkdir(parents=True, exist_ok=True)
        registered_path.write_text(json.dumps({"port": 999999}))

        with pytest.raises(DevConfigError) as excinfo:
            resolve_dev_config(
                cwd=tmp_path,
                host=_HOST,
                cli_port=None,
                cli_db=None,
                registered_service_config_path=registered_path,
            )
        message = str(excinfo.value)
        assert str(registered_path) in message
        assert "port" in message

    def test_zero_port_stops_startup(self, tmp_path: Path) -> None:
        """The lower bound is exclusive: 0 is not a valid explicit port choice."""
        registered_path = tmp_path / "registered-service.json"
        registered_path.parent.mkdir(parents=True, exist_ok=True)
        registered_path.write_text(json.dumps({"port": 0}))

        with pytest.raises(DevConfigError) as excinfo:
            resolve_dev_config(
                cwd=tmp_path,
                host=_HOST,
                cli_port=None,
                cli_db=None,
                registered_service_config_path=registered_path,
            )
        assert "port" in str(excinfo.value)

    def test_update_check_is_accepted_and_kept(self, tmp_path: Path) -> None:
        registered_path = tmp_path / "registered-service.json"
        registered_path.write_text(json.dumps({"port": 9600, "update_check": False}))

        config = resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=None,
            cli_db=None,
            registered_service_config_path=registered_path,
        )

        assert config.port == 9600
        assert json.loads(registered_path.read_text())["update_check"] is False

    @pytest.mark.parametrize("value", ["false", 0, None])
    def test_wrong_typed_update_check_stops_startup(self, tmp_path: Path, value: object) -> None:
        registered_path = tmp_path / "registered-service.json"
        registered_path.write_text(json.dumps({"update_check": value}))

        with pytest.raises(DevConfigError, match="'update_check' must be a boolean"):
            resolve_dev_config(
                cwd=tmp_path,
                host=_HOST,
                cli_port=None,
                cli_db=None,
                registered_service_config_path=registered_path,
            )

    @pytest.mark.parametrize(
        ("content", "expected"),
        [('{"update_check": false,}', False), ('{"update_check": false}', False), ("{}", None)],
    )
    def test_publishing_a_pin_never_switches_the_update_check_on(
        self, tmp_path: Path, content: str, expected: bool | None
    ) -> None:
        """A pinned service replaces a record it cannot read, which counts as switched off."""
        registered_path = tmp_path / "registered-service.json"
        registered_path.write_text(content)

        publish_pinned_endpoint(tmp_path, 9600, 42, registered_path)

        assert json.loads(registered_path.read_text()).get("update_check") is expected


# ---------------------------------------------------------------------------
# resolve_dev_config — first start (no dev.json yet)
# ---------------------------------------------------------------------------


class TestResolveDevConfigFirstStart:
    def test_creates_dev_json(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        (tmp_path / ".artalized").mkdir()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            dev_json = tmp_path / ".artalized" / "dev.json"
            assert dev_json.exists()
            data = json.loads(dev_json.read_text())
            assert isinstance(data["port"], int)
            assert data["port"] > 0
            assert "state_db_path" in data
            assert "workspace_path" in data
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_pre_bound_socket_is_set(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        (tmp_path / ".artalized").mkdir()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.pre_bound_socket is not None
            assert config.pre_bound_socket.getsockname()[1] == config.port
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_state_db_path_inside_project(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        (tmp_path / ".artalized").mkdir()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.state_db_path == tmp_path / ".artalized" / "state.db"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_workspace_path_includes_project_name(self, tmp_path: Path) -> None:
        project = tmp_path / "my-project"
        project.mkdir()
        (project / ".git").mkdir()
        (project / ".git" / "HEAD").touch()
        (project / ".artalized").mkdir()
        config = resolve_dev_config(cwd=project, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert "my-project" in str(config.workspace_path)
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_config_dir_overrides_cwd_search(self, tmp_path: Path) -> None:
        # config_dir points to a dir with .artalized/, but cwd has none.
        anchor = tmp_path / "anchor"
        anchor.mkdir()
        (anchor / ".artalized").mkdir()
        other = tmp_path / "other"
        other.mkdir()
        config = resolve_dev_config(
            cwd=other, host=_HOST, cli_port=None, cli_db=None, config_dir=anchor
        )
        try:
            assert config.config_path == anchor / ".artalized" / "dev.json"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_a_linked_working_directory_belongs_to_the_checkout_it_points_into(
        self, tmp_path: Path
    ) -> None:
        checkout = tmp_path / "checkout"
        (checkout / ".git").mkdir(parents=True)
        (checkout / ".git" / "HEAD").touch()
        (checkout / ".artalized").mkdir()
        (checkout / "folder").mkdir()
        link = tmp_path / "link"
        link.symlink_to(checkout / "folder")

        config = resolve_dev_config(cwd=link, host=_HOST, cli_port=None, cli_db=None)
        if config.pre_bound_socket:
            config.pre_bound_socket.close()

        assert config.config_path == checkout / ".artalized" / "dev.json"
        assert server_config_location(link) == checkout / ".artalized" / "server.json"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind((_HOST, 0))
        return probe.getsockname()[1]


class TestResolveDevConfigFirstStartFlags:
    """REQ-BUG-028: --port and --db are per-run overrides on a first start too."""

    @staticmethod
    def _empty_workspace(tmp_path: Path) -> Path:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        (tmp_path / ".artalized").mkdir()
        return tmp_path

    def test_port_flag_is_bound_and_reported(self, tmp_path: Path) -> None:
        workspace = self._empty_workspace(tmp_path)
        requested = _free_port()
        config = resolve_dev_config(cwd=workspace, host=_HOST, cli_port=requested, cli_db=None)
        try:
            assert config.port == requested
            assert config.pre_bound_socket is not None
            assert config.pre_bound_socket.getsockname()[1] == requested
            assert config.port_source == "--port flag"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_db_flag_is_used_and_reported(self, tmp_path: Path) -> None:
        workspace = self._empty_workspace(tmp_path)
        requested_db = tmp_path / "elsewhere" / "custom.db"
        config = resolve_dev_config(cwd=workspace, host=_HOST, cli_port=None, cli_db=requested_db)
        try:
            assert config.state_db_path == requested_db
            assert config.state_db_source == "--db flag"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_port_clash_raises_dev_config_error(self, tmp_path: Path) -> None:
        workspace = self._empty_workspace(tmp_path)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as holder:
            holder.bind((_HOST, 0))
            holder.listen()
            held_port = holder.getsockname()[1]
            with pytest.raises(DevConfigError) as excinfo:
                resolve_dev_config(cwd=workspace, host=_HOST, cli_port=held_port, cli_db=None)
        message = str(excinfo.value)
        assert str(held_port) in message
        assert str(workspace / ".artalized" / "dev.json") in message

    def test_failed_first_start_leaves_no_dev_json(self, tmp_path: Path) -> None:
        workspace = self._empty_workspace(tmp_path)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as holder:
            holder.bind((_HOST, 0))
            holder.listen()
            with pytest.raises(DevConfigError):
                resolve_dev_config(
                    cwd=workspace,
                    host=_HOST,
                    cli_port=holder.getsockname()[1],
                    cli_db=None,
                )
        assert not (workspace / ".artalized" / "dev.json").exists()

    def test_written_dev_json_records_derived_defaults_not_flags(self, tmp_path: Path) -> None:
        workspace = self._empty_workspace(tmp_path)
        requested = _free_port()
        requested_db = tmp_path / "elsewhere" / "custom.db"
        config = resolve_dev_config(
            cwd=workspace, host=_HOST, cli_port=requested, cli_db=requested_db
        )
        try:
            data = json.loads((workspace / ".artalized" / "dev.json").read_text())
            assert data["port"] > 0
            assert data["port"] != requested
            assert data["state_db_path"] == str(workspace / ".artalized" / "state.db")
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_next_start_without_flags_uses_recorded_defaults(self, tmp_path: Path) -> None:
        workspace = self._empty_workspace(tmp_path)
        first = resolve_dev_config(
            cwd=workspace, host=_HOST, cli_port=_free_port(), cli_db=tmp_path / "custom.db"
        )
        first.pre_bound_socket.close()
        second = resolve_dev_config(cwd=workspace, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert second.state_db_path == workspace / ".artalized" / "state.db"
            assert second.port == int(json.loads(second.config_path.read_text())["port"])
        finally:
            if second.pre_bound_socket:
                second.pre_bound_socket.close()


# ---------------------------------------------------------------------------
# resolve_dev_config — subsequent start (dev.json already exists)
# ---------------------------------------------------------------------------


class TestResolveDevConfigSubsequentStart:
    def _write_dev_json(self, tmp_path: Path, port: int) -> Path:
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / ".git" / "HEAD").touch()
        artalized = tmp_path / ".artalized"
        artalized.mkdir(exist_ok=True)
        dev_json = artalized / "dev.json"
        write_dev_config(dev_json, port, tmp_path / ".artalized" / "state.db", tmp_path / "ws")
        return dev_json

    def _free_port(self) -> int:
        with socket.socket() as s:
            s.bind((_HOST, 0))
            return s.getsockname()[1]

    def test_reads_persisted_port(self, tmp_path: Path) -> None:
        free = self._free_port()
        self._write_dev_json(tmp_path, free)
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.port == free
            assert config.pre_bound_socket is not None
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_cli_port_overrides_config_transiently(self, tmp_path: Path) -> None:
        file_port = self._free_port()
        self._write_dev_json(tmp_path, file_port)
        cli_port = self._free_port()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=cli_port, cli_db=None)
        try:
            assert config.port == cli_port
            # Dev.json must NOT be rewritten with the CLI port (OQ-005).
            data = json.loads((tmp_path / ".artalized" / "dev.json").read_text())
            assert data["port"] == file_port
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_cli_db_overrides_config_transiently(self, tmp_path: Path) -> None:
        free = self._free_port()
        self._write_dev_json(tmp_path, free)
        alt_db = Path("/tmp/override.db")
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=alt_db)
        try:
            assert config.state_db_path == alt_db
            # Dev.json must NOT be rewritten.
            data = json.loads((tmp_path / ".artalized" / "dev.json").read_text())
            assert data["state_db_path"] != str(alt_db)
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_eaddrinuse_raises_dev_config_error(self, tmp_path: Path) -> None:
        with socket.socket() as holder:
            holder.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            holder.bind((_HOST, 0))
            holder.listen(1)
            used_port = holder.getsockname()[1]
            self._write_dev_json(tmp_path, used_port)
            with pytest.raises(DevConfigError, match="already in use"):
                resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)

    def test_eaddrinuse_message_names_port(self, tmp_path: Path) -> None:
        with socket.socket() as holder:
            holder.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            holder.bind((_HOST, 0))
            holder.listen(1)
            used_port = holder.getsockname()[1]
            self._write_dev_json(tmp_path, used_port)
            with pytest.raises(DevConfigError) as exc_info:
                resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
            assert str(used_port) in str(exc_info.value)

    def test_eaddrinuse_message_names_config_path(self, tmp_path: Path) -> None:
        with socket.socket() as holder:
            holder.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            holder.bind((_HOST, 0))
            holder.listen(1)
            used_port = holder.getsockname()[1]
            self._write_dev_json(tmp_path, used_port)
            with pytest.raises(DevConfigError) as exc_info:
                resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
            assert "dev.json" in str(exc_info.value)


# ---------------------------------------------------------------------------
# resolve_dev_config — in-workspace auto-create (AC-002)
# ---------------------------------------------------------------------------


class TestResolveDevConfigAutoCreate:
    """AC-002: in-workspace launch, no .artalized/ — server auto-creates at workspace root."""

    def test_autocreates_artalized_dir(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert (tmp_path / ".artalized").is_dir()
            assert (tmp_path / ".artalized" / "dev.json").exists()
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_autocreate_from_subdirectory(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        subdir = tmp_path / "a" / "b"
        subdir.mkdir(parents=True)
        config = resolve_dev_config(cwd=subdir, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert (tmp_path / ".artalized" / "dev.json").exists()
            assert config.config_path == tmp_path / ".artalized" / "dev.json"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_autocreate_binds_socket(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.pre_bound_socket is not None
            assert config.config_path is not None
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_no_fallback_defaults_when_in_workspace(self, tmp_path: Path) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.config_path is not None
            assert config.pre_bound_socket is not None
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_worktree_git_file_is_recognised(self, tmp_path: Path) -> None:
        # .git file (not directory) signals a worktree
        (tmp_path / ".git").write_text("gitdir: ../../.git/worktrees/test")
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert (tmp_path / ".artalized" / "dev.json").exists()
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_two_workspaces_get_distinct_ports_and_dbs(self, tmp_path: Path) -> None:
        # AC-003: two concurrent workspaces must observe disjoint port + state_db.
        ws_a = tmp_path / "ws-a"
        ws_a.mkdir()
        (ws_a / ".git").mkdir()
        (ws_a / ".git" / "HEAD").touch()

        ws_b = tmp_path / "ws-b"
        ws_b.mkdir()
        (ws_b / ".git").mkdir()
        (ws_b / ".git" / "HEAD").touch()

        cfg_a = resolve_dev_config(cwd=ws_a, host=_HOST, cli_port=None, cli_db=None)
        cfg_b = resolve_dev_config(cwd=ws_b, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert cfg_a.port != cfg_b.port
            assert str(cfg_a.state_db_path).startswith(str(ws_a))
            assert str(cfg_b.state_db_path).startswith(str(ws_b))
            assert cfg_a.config_path == ws_a / ".artalized" / "dev.json"
            assert cfg_b.config_path == ws_b / ".artalized" / "dev.json"
        finally:
            if cfg_a.pre_bound_socket:
                cfg_a.pre_bound_socket.close()
            if cfg_b.pre_bound_socket:
                cfg_b.pre_bound_socket.close()


# ---------------------------------------------------------------------------
# resolve_dev_config — home-level dev.json warning (OQ-003)
# ---------------------------------------------------------------------------


class TestResolveDevConfigHomeWarning:
    """OQ-003: warn when ~/.artalized/dev.json exists (would previously have been used)."""

    @pytest.mark.usefixtures("isolated_environment")
    def test_warns_when_home_dev_json_exists(
        self, tmp_path: Path, capsys: pytest.CaptureFixture
    ) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        home_dev_json = Path.home() / ".artalized" / "dev.json"
        home_dev_json.parent.mkdir()
        home_dev_json.write_text('{"port":9999,"state_db_path":"/x","workspace_path":"/y"}')
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            captured = capsys.readouterr()
            assert "Warning" in captured.out
            assert str(home_dev_json) in captured.out
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    @pytest.mark.usefixtures("isolated_environment")
    def test_no_warning_when_home_dev_json_absent(
        self, tmp_path: Path, capsys: pytest.CaptureFixture
    ) -> None:
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        assert not (Path.home() / ".artalized" / "dev.json").exists()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            captured = capsys.readouterr()
            assert "Warning" not in captured.out
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()


# ---------------------------------------------------------------------------
# resolve_log_path — launcher-provided server log
# ---------------------------------------------------------------------------


class TestResolveLogPath:
    def test_returns_path_when_set(self) -> None:
        assert resolve_log_path({SERVER_LOG_ENV_VAR: "/repo/.artalized/server.log"}) == Path(
            "/repo/.artalized/server.log"
        )

    def test_returns_none_when_unset(self) -> None:
        assert resolve_log_path({}) is None

    def test_returns_none_when_blank(self) -> None:
        """A variable exported empty by a launcher must not become Path('.')."""
        assert resolve_log_path({SERVER_LOG_ENV_VAR: "   "}) is None

    def test_reads_process_environment_by_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(SERVER_LOG_ENV_VAR, "/x/server.log")
        assert resolve_log_path() == Path("/x/server.log")


# ---------------------------------------------------------------------------
# log_path persistence in dev.json
# ---------------------------------------------------------------------------


class TestLogPathPersistence:
    def _free_port(self) -> int:
        with socket.socket() as s:
            s.bind((_HOST, 0))
            return s.getsockname()[1]

    def _make_workspace(self, tmp_path: Path) -> Path:
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / ".git" / "HEAD").touch()
        (tmp_path / ".artalized").mkdir(exist_ok=True)
        return tmp_path / ".artalized" / "dev.json"

    def test_write_omits_field_when_log_path_is_none(self, tmp_path: Path) -> None:
        path = tmp_path / "dev.json"
        write_dev_config(path, 1, Path("/db"), Path("/ws"))
        assert "log_path" not in json.loads(path.read_text())

    def test_write_records_field_when_log_path_given(self, tmp_path: Path) -> None:
        path = tmp_path / "dev.json"
        write_dev_config(path, 1, Path("/db"), Path("/ws"), Path("/repo/.artalized/server.log"))
        assert json.loads(path.read_text())["log_path"] == "/repo/.artalized/server.log"

    def test_read_accepts_config_without_log_path(self, tmp_path: Path) -> None:
        """dev.json files written before the field existed stay valid."""
        path = tmp_path / "dev.json"
        write_dev_config(path, 1, Path("/db"), Path("/ws"))
        assert "log_path" not in read_dev_config(path)

    def test_first_start_persists_log_path(self, tmp_path: Path) -> None:
        dev_json = self._make_workspace(tmp_path)
        log = tmp_path / ".artalized" / "server.log"
        config = resolve_dev_config(
            cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None, log_path=log
        )
        try:
            assert config.log_path == log
            assert json.loads(dev_json.read_text())["log_path"] == str(log)
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_subsequent_start_backfills_missing_log_path(self, tmp_path: Path) -> None:
        """The transition case: an existing dev.json predates the field and must gain it."""
        dev_json = self._make_workspace(tmp_path)
        port = self._free_port()
        write_dev_config(dev_json, port, tmp_path / "state.db", tmp_path / "ws")
        log = tmp_path / ".artalized" / "server.log"
        config = resolve_dev_config(
            cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None, log_path=log
        )
        try:
            persisted = json.loads(dev_json.read_text())
            assert persisted["log_path"] == str(log)
            assert persisted["port"] == port
            assert persisted["state_db_path"] == str(tmp_path / "state.db")
            assert config.log_path == log
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_subsequent_start_updates_changed_log_path(self, tmp_path: Path) -> None:
        dev_json = self._make_workspace(tmp_path)
        port = self._free_port()
        write_dev_config(dev_json, port, tmp_path / "state.db", tmp_path / "ws", Path("/old.log"))
        new_log = tmp_path / ".artalized" / "server.log"
        config = resolve_dev_config(
            cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None, log_path=new_log
        )
        try:
            assert json.loads(dev_json.read_text())["log_path"] == str(new_log)
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_subsequent_start_without_log_path_keeps_persisted_value(self, tmp_path: Path) -> None:
        """Starting the server by hand must not erase the launcher-recorded path."""
        dev_json = self._make_workspace(tmp_path)
        port = self._free_port()
        write_dev_config(dev_json, port, tmp_path / "state.db", tmp_path / "ws", Path("/kept.log"))
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert json.loads(dev_json.read_text())["log_path"] == "/kept.log"
            assert config.log_path == Path("/kept.log")
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_cli_port_override_is_not_written_back_alongside_log_path(self, tmp_path: Path) -> None:
        """The log-path write-back must not accidentally persist a transient --port."""
        dev_json = self._make_workspace(tmp_path)
        persisted_port = self._free_port()
        override_port = self._free_port()
        write_dev_config(dev_json, persisted_port, tmp_path / "state.db", tmp_path / "ws")
        log = tmp_path / ".artalized" / "server.log"
        config = resolve_dev_config(
            cwd=tmp_path,
            host=_HOST,
            cli_port=override_port,
            cli_db=None,
            log_path=log,
        )
        try:
            assert config.port == override_port
            assert json.loads(dev_json.read_text())["port"] == persisted_port
            assert json.loads(dev_json.read_text())["log_path"] == str(log)
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_anchorless_fallback_carries_log_path(self, tmp_path: Path) -> None:
        """No .git anywhere: no dev.json is written, but the log path is still
        reported, and config_path now names the registered-service record
        (REQ-PLATFORM-049) rather than being unset."""
        deep = tmp_path / "nowhere"
        deep.mkdir()
        log = tmp_path / "server.log"
        registered_path = tmp_path / "registered-service.json"
        config = resolve_dev_config(
            cwd=deep,
            host=_HOST,
            cli_port=None,
            cli_db=None,
            config_dir=deep,
            log_path=log,
            registered_service_config_path=registered_path,
        )
        assert config.config_path == registered_path
        assert config.log_path == log


# ---------------------------------------------------------------------------
# sandbox_mode persistence and ARTALIZED_SANDBOX precedence (arch-005)
# ---------------------------------------------------------------------------


class TestSandboxModePersistence:
    """dev.json's sandbox_mode field, and its precedence against the ambient env var."""

    def _free_port(self) -> int:
        with socket.socket() as s:
            s.bind((_HOST, 0))
            return s.getsockname()[1]

    def _make_workspace(self, tmp_path: Path) -> Path:
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / ".git" / "HEAD").touch()
        (tmp_path / ".artalized").mkdir(exist_ok=True)
        return tmp_path / ".artalized" / "dev.json"

    def test_write_omits_field_when_sandbox_mode_is_none(self, tmp_path: Path) -> None:
        path = tmp_path / "dev.json"
        write_dev_config(path, 1, Path("/db"), Path("/ws"))
        assert "sandbox_mode" not in json.loads(path.read_text())

    def test_write_records_field_when_sandbox_mode_given(self, tmp_path: Path) -> None:
        path = tmp_path / "dev.json"
        write_dev_config(path, 1, Path("/db"), Path("/ws"), sandbox_mode="disabled")
        assert json.loads(path.read_text())["sandbox_mode"] == "disabled"

    def test_read_accepts_config_without_sandbox_mode(self, tmp_path: Path) -> None:
        """dev.json files written before the field existed stay valid."""
        path = tmp_path / "dev.json"
        write_dev_config(path, 1, Path("/db"), Path("/ws"))
        assert "sandbox_mode" not in read_dev_config(path)

    def test_first_start_with_no_ambient_env_var_persists_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Absent an operator opinion, no default is invented or persisted."""
        monkeypatch.delenv(SANDBOX_MODE_ENV_VAR, raising=False)
        dev_json = self._make_workspace(tmp_path)
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.sandbox_mode is None
            assert "sandbox_mode" not in json.loads(dev_json.read_text())
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_first_start_with_ambient_env_var_persists_it(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The first observed ambient value becomes the discoverable default."""
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "disabled")
        dev_json = self._make_workspace(tmp_path)
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.sandbox_mode == "disabled"
            assert json.loads(dev_json.read_text())["sandbox_mode"] == "disabled"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_subsequent_start_with_no_ambient_env_var_uses_persisted_default(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Case: the operator relies on the discoverable default from dev.json."""
        monkeypatch.delenv(SANDBOX_MODE_ENV_VAR, raising=False)
        dev_json = self._make_workspace(tmp_path)
        port = self._free_port()
        write_dev_config(
            dev_json,
            port,
            tmp_path / "state.db",
            tmp_path / "ws",
            sandbox_mode="enforced",
        )
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.sandbox_mode == "enforced"
            # Unchanged: no rewrite happens when nothing about it changed.
            assert json.loads(dev_json.read_text())["sandbox_mode"] == "enforced"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_a_file_in_the_project_cannot_switch_the_sandbox_off(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.delenv(SANDBOX_MODE_ENV_VAR, raising=False)
        dev_json = self._make_workspace(tmp_path)
        write_dev_config(
            dev_json,
            self._free_port(),
            tmp_path / "state.db",
            tmp_path / "ws",
            sandbox_mode="disabled",
        )
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        if config.pre_bound_socket:
            config.pre_bound_socket.close()
        assert config.sandbox_mode == "enforced"
        assert "cannot switch the sandbox off" in capsys.readouterr().out

    def test_ambient_env_var_wins_over_a_different_persisted_value(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Case: an explicit ambient override for this one run beats the persisted default."""
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "disabled")
        dev_json = self._make_workspace(tmp_path)
        port = self._free_port()
        write_dev_config(
            dev_json,
            port,
            tmp_path / "state.db",
            tmp_path / "ws",
            sandbox_mode="enforced",
        )
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.sandbox_mode == "disabled"
            # The explicit override also refreshes the discoverable default.
            assert json.loads(dev_json.read_text())["sandbox_mode"] == "disabled"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_ambient_env_var_matching_the_persisted_value_does_not_rewrite(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "enforced")
        dev_json = self._make_workspace(tmp_path)
        port = self._free_port()
        write_dev_config(
            dev_json,
            port,
            tmp_path / "state.db",
            tmp_path / "ws",
            sandbox_mode="enforced",
        )
        before = dev_json.read_text()
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.sandbox_mode == "enforced"
            assert dev_json.read_text() == before
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_empty_ambient_env_var_is_treated_as_unset(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unset shell expansion (ARTALIZED_SANDBOX=) must not read as a deliberate override."""
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "")
        dev_json = self._make_workspace(tmp_path)
        port = self._free_port()
        write_dev_config(
            dev_json,
            port,
            tmp_path / "state.db",
            tmp_path / "ws",
            sandbox_mode="enforced",
        )
        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            assert config.sandbox_mode == "enforced"
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()


class TestSandboxModeValidationAndVisibility:
    """An unrecognised mode fails this start; a non-enforced one is announced.

    `sandbox_mode` used to be re-exported into the environment of every engine
    subprocess unvalidated, so a typo started the server cleanly and then broke
    every run mid-flight (`engine_config.load_sandbox_settings` raises on an
    unrecognised value). And `disabled` -- extension confinement off for every
    run this server spawns -- was a silent property of a dev.json nobody
    re-reads.
    """

    def _make_workspace(self, tmp_path: Path) -> Path:
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / ".git" / "HEAD").touch()
        (tmp_path / ".artalized").mkdir(exist_ok=True)
        return tmp_path / ".artalized" / "dev.json"

    def _free_port(self) -> int:
        with socket.socket() as s:
            s.bind((_HOST, 0))
            return s.getsockname()[1]

    def test_every_engine_mode_is_accepted(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for mode in SANDBOX_MODES:
            monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, mode)
            path = tmp_path / f"dev-{mode}.json"
            write_dev_config(path, 1, Path("/db"), Path("/ws"), sandbox_mode=mode)

            assert read_dev_config(path)["sandbox_mode"] == mode

    def test_an_unrecognised_ambient_mode_fails_the_start(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "enabled")
        self._make_workspace(tmp_path)

        with pytest.raises(DevConfigError) as exc_info:
            resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)

        message = str(exc_info.value)
        assert SANDBOX_MODE_ENV_VAR in message
        assert "enabled" in message
        assert "enforced" in message

    def test_an_unrecognised_persisted_mode_fails_the_start(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(SANDBOX_MODE_ENV_VAR, raising=False)
        dev_json = self._make_workspace(tmp_path)
        write_dev_config(
            dev_json,
            self._free_port(),
            tmp_path / "state.db",
            tmp_path / "ws",
        )
        data = json.loads(dev_json.read_text())
        data["sandbox_mode"] = "off"
        dev_json.write_text(json.dumps(data))

        with pytest.raises(DevConfigError) as exc_info:
            resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)

        message = str(exc_info.value)
        assert "sandbox_mode" in message
        assert "off" in message

    def test_a_non_string_persisted_mode_fails_the_start(self, tmp_path: Path) -> None:
        """A JSON `true` is not a mode, and must not reach the engine as one."""
        path = tmp_path / "dev.json"
        path.write_text(
            json.dumps(
                {
                    "port": 1,
                    "state_db_path": "/db",
                    "workspace_path": "/ws",
                    "sandbox_mode": True,
                }
            )
        )

        with pytest.raises(DevConfigError):
            read_dev_config(path)

    def test_a_disabled_mode_is_announced_on_every_start(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
    ) -> None:
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, SANDBOX_MODE_DISABLED)
        self._make_workspace(tmp_path)

        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            output = capsys.readouterr().out
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

        assert SANDBOX_MODE_DISABLED in output
        assert "confinement" in output

    def test_an_enforced_mode_is_not_announced(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
    ) -> None:
        """The warning has to mean something; the safe default must stay quiet."""
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, SANDBOX_MODE_ENFORCED)
        self._make_workspace(tmp_path)

        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            output = capsys.readouterr().out
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

        assert "confinement" not in output


class TestRecordServerRuntime:
    def _record(self, path: Path, **overrides: object) -> None:
        arguments = {
            "version": "1.2.3",
            "pid": 4242,
            "started_at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
            "install_path": Path("/opt/site-packages"),
        }
        arguments.update(overrides)
        record_server_runtime(path, **arguments)

    def test_first_start_writes_the_four_runtime_fields(self, tmp_path: Path) -> None:
        config = tmp_path / "dev.json"
        write_dev_config(config, 9000, tmp_path / "s.db", tmp_path)

        self._record(config)

        data = json.loads(config.read_text())
        assert data["server_version"] == "1.2.3"
        assert data["server_pid"] == 4242
        assert data["server_started_at"] == "2026-01-02T03:04:05+00:00"
        assert data["server_install_path"] == "/opt/site-packages"
        assert data["port"] == 9000

    def test_persisted_keys_survive_and_are_still_readable(self, tmp_path: Path) -> None:
        config = tmp_path / "dev.json"
        write_dev_config(
            config, 9000, tmp_path / "s.db", tmp_path, tmp_path / "log", SANDBOX_MODE_ENFORCED
        )

        self._record(config)

        data = read_dev_config(config)
        assert data["log_path"] == str(tmp_path / "log")
        assert data["sandbox_mode"] == SANDBOX_MODE_ENFORCED
        assert data["state_db_path"] == str(tmp_path / "s.db")

    def test_rerecording_updates_pid_time_and_version(self, tmp_path: Path) -> None:
        config = tmp_path / "dev.json"
        write_dev_config(config, 9000, tmp_path / "s.db", tmp_path)
        self._record(config)

        self._record(config, version="2.0.0", pid=7, started_at=datetime(2027, 1, 1, tzinfo=UTC))

        data = json.loads(config.read_text())
        assert (data["server_version"], data["server_pid"]) == ("2.0.0", 7)
        assert data["server_started_at"].startswith("2027-01-01")
        assert data["port"] == 9000

    def test_no_temp_files_left_behind(self, tmp_path: Path) -> None:
        config = tmp_path / "dev.json"
        write_dev_config(config, 9000, tmp_path / "s.db", tmp_path)
        self._record(config)
        assert [entry.name for entry in tmp_path.iterdir()] == ["dev.json"]


class TestRecordRuntimeIdentityFromMain:
    def test_port_override_refreshes_runtime_fields_but_keeps_persisted_port(
        self, tmp_path: Path
    ) -> None:
        from artalized_server.__main__ import _record_runtime_identity
        from artalized_server.dev_config import DevConfig

        config = tmp_path / "dev.json"
        write_dev_config(config, 9000, tmp_path / "s.db", tmp_path)
        overridden = DevConfig(
            port=1234,
            state_db_path=tmp_path / "other.db",
            workspace_path=tmp_path,
            config_path=config,
            pre_bound_socket=None,
        )

        _record_runtime_identity(overridden)

        data = json.loads(config.read_text())
        assert data["port"] == 9000
        assert data["state_db_path"] == str(tmp_path / "s.db")
        assert data["server_pid"] > 0
        assert data["server_install_path"]

    def test_skipped_without_a_dev_json(self, tmp_path: Path) -> None:
        from artalized_server.__main__ import _record_runtime_identity
        from artalized_server.dev_config import DevConfig

        _record_runtime_identity(
            DevConfig(
                port=1,
                state_db_path=tmp_path / "s.db",
                workspace_path=tmp_path,
                config_path=None,
                pre_bound_socket=None,
            )
        )
        assert list(tmp_path.iterdir()) == []
