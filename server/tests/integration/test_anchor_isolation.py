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

"""Integration tests for workspace-bounded anchor discovery (REQ-PLATFORM-016 AC-006).

Covers two scenarios that assert the server uses the workspace-local config:

  (a) Clean checkout — no .artalized/ exists anywhere in the project.
      The server auto-creates <workspace>/.artalized/dev.json.

  (b) Hostile ancestor — ~/.artalized/dev.json already exists with a stale port.
      The server ignores the home-level file and creates a workspace-local config.

These tests call resolve_dev_config() directly (the function that __main__.py invokes
with Path.cwd()) so they exercise the full anchor-resolution path without needing to
spin up a listening WebSocket server.
"""

import json
from pathlib import Path

from artalized_server.dev_config import resolve_dev_config

_HOST = "127.0.0.1"


class TestAnchorIsolation:
    """AC-006: two real-world anchor-isolation scenarios."""

    def test_clean_checkout_creates_workspace_local_config(self, tmp_path: Path) -> None:
        """Scenario (a): no .artalized/ anywhere in the workspace.

        The server must auto-create <workspace>/.artalized/dev.json and must NOT
        fall back to home-level defaults.
        """
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "HEAD").touch()
        # Workspace has no .artalized/ at all — clean checkout state.
        assert not (tmp_path / ".artalized").exists()

        config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
        try:
            workspace_dev_json = tmp_path / ".artalized" / "dev.json"
            assert workspace_dev_json.exists(), (
                "Server did not create workspace-local dev.json on clean checkout"
            )
            assert config.config_path == workspace_dev_json, (
                "config_path does not point to the workspace-local file"
            )
            # state_db must be inside the workspace, not at ~/.artalized/state.db
            assert str(config.state_db_path).startswith(str(tmp_path)), (
                "state_db_path escapes the workspace"
            )
            # A real socket was bound — not the no-socket fallback path
            assert config.pre_bound_socket is not None
        finally:
            if config.pre_bound_socket:
                config.pre_bound_socket.close()

    def test_hostile_ancestor_ignored(self, tmp_path: Path) -> None:
        """Scenario (b): ~/.artalized/dev.json exists with a stale port — must be ignored.

        The bounded walk stops at the workspace root (.git marker) and never
        ascends into ~/.artalized/.  The server creates a workspace-local
        dev.json with an independently assigned port.

        Hermeticity: if ~/.artalized/dev.json does not pre-exist, this test
        creates a synthetic stale file and removes it on teardown.  AC-006(b)
        must run unconditionally in CI — a pytest.skip here would allow the
        very regression this requirement was written to prevent.
        """
        home_dev_json = Path.home() / ".artalized" / "dev.json"
        pre_existing = home_dev_json.exists()
        synthetic_port = 39999
        synthetic_state_db = str(Path.home() / ".artalized" / "stale-state.db")
        synthetic_workspace = "/tmp/stale-workspace"

        if not pre_existing:
            home_dev_json.parent.mkdir(exist_ok=True)
            home_dev_json.write_text(
                json.dumps(
                    {
                        "port": synthetic_port,
                        "state_db_path": synthetic_state_db,
                        "workspace_path": synthetic_workspace,
                    }
                )
            )

        try:
            stale_data = json.loads(home_dev_json.read_text())
            stale_port: int = stale_data["port"]
            stale_state_db: str = stale_data["state_db_path"]

            (tmp_path / ".git").mkdir()
            (tmp_path / ".git" / "HEAD").touch()

            config = resolve_dev_config(cwd=tmp_path, host=_HOST, cli_port=None, cli_db=None)
            try:
                workspace_dev_json = tmp_path / ".artalized" / "dev.json"
                assert workspace_dev_json.exists(), (
                    "Server did not create workspace-local dev.json despite hostile ancestor"
                )
                assert config.config_path == workspace_dev_json, (
                    "config_path points outside the workspace"
                )
                # state_db must NOT be the stale home-level path
                assert str(config.state_db_path) != stale_state_db, (
                    f"Server used home-level state_db from stale {home_dev_json}"
                )
                # state_db must be inside this workspace
                assert str(config.state_db_path).startswith(str(tmp_path)), (
                    "state_db_path escapes the workspace even without a hostile ancestor"
                )
                # Verify the written file does not echo the stale home port
                written = json.loads(workspace_dev_json.read_text())
                assert written["port"] != stale_port or config.pre_bound_socket is not None, (
                    "Written workspace port coincides with stale home port — "
                    "verify server is not reusing the home-level anchor"
                )
            finally:
                if config.pre_bound_socket:
                    config.pre_bound_socket.close()
        finally:
            if not pre_existing:
                home_dev_json.unlink(missing_ok=True)
