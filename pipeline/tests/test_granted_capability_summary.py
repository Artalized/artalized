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

"""Unit tests for `runner.granted_capability_summary` (REQ-PIPELINE-072 AC-002)."""

import json
import sqlite3

import pytest

from artalized_pipeline.models import NodeType
from artalized_pipeline.runner import granted_capability_summary


def _seed_grant_db(db_path, pipeline_id: str, pack: str, capability: str) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS pipelines (id TEXT PRIMARY KEY, pack TEXT)")
        conn.execute(
            "INSERT OR REPLACE INTO pipelines (id, pack) VALUES (?, ?)",
            (pipeline_id, pack),
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS pack_capability_grants ("
            "pack TEXT NOT NULL, capability TEXT NOT NULL, granted_at TEXT NOT NULL)"
        )
        conn.execute(
            "INSERT INTO pack_capability_grants (pack, capability, granted_at) "
            "VALUES (?, ?, '2026-01-01T00:00:00Z')",
            (pack, capability),
        )
        conn.commit()
    finally:
        conn.close()


class TestGrantedCapabilitySummary:
    def test_non_extension_node_grants_nothing(self, tmp_path):
        assert granted_capability_summary(NodeType.SCRIPT, tmp_path, None, "pipe") == ()
        assert granted_capability_summary(NodeType.START, tmp_path, None, "pipe") == ()

    @pytest.mark.parametrize(
        ("node_type", "expected"),
        [
            (NodeType.SCRIPT, ("git_signing",)),
            (NodeType.AGENT, ("network", "git_signing")),
            (NodeType.AGENT_ROUTER, ("network",)),
            (NodeType.START, ()),
        ],
    )
    def test_git_signing_is_listed_for_script_and_agent_nodes_only(
        self, tmp_path, node_type, expected
    ):
        db_path = tmp_path / "state.db"
        _seed_grant_db(db_path, "pipe", "", "git_signing")

        assert granted_capability_summary(node_type, tmp_path, db_path, "pipe") == expected

    def test_git_signing_is_not_listed_when_the_pack_lacks_the_grant(self, tmp_path):
        db_path = tmp_path / "state.db"
        _seed_grant_db(db_path, "pipe", "", "some_other_capability")

        assert granted_capability_summary(NodeType.SCRIPT, tmp_path, db_path, "pipe") == ()
        assert granted_capability_summary(NodeType.AGENT, tmp_path, db_path, "pipe") == ("network",)

    def test_agent_node_grants_network_only_by_default(self, tmp_path):
        # No db is available for the pack grant check, so it is denied.
        assert granted_capability_summary(NodeType.AGENT, tmp_path, None, "pipe") == ("network",)

    def test_logic_node_grants_network_too(self, tmp_path):
        # execute_agent_router_node invokes the same AI tool CLI an agent node
        # does, via the same _agent_extension_policy(..., network=True)
        # call, so it crosses the same boundary and must be summarized
        # identically to AGENT.
        assert granted_capability_summary(NodeType.AGENT_ROUTER, tmp_path, None, "pipe") == (
            "network",
        )

    def test_agent_node_grants_oauth_session_only_when_setting_and_grant_both_pass(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.delenv("ARTALIZED_SANDBOX_OAUTH_SESSION", raising=False)
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir(parents=True, exist_ok=True)
        (artalized_dir / "server.local.json").write_text(
            json.dumps({"sandbox_oauth_session": "granted"})
        )
        db_path = tmp_path / "state.db"

        # Setting alone, no pack grant row: still denied (double gate).
        _seed_grant_db(db_path, "pipe", "", "some_other_capability")
        assert granted_capability_summary(NodeType.AGENT, tmp_path, db_path, "pipe") == ("network",)

        # Both gates pass: network + oauth_session.
        _seed_grant_db(db_path, "pipe", "", "oauth_session")
        assert granted_capability_summary(NodeType.AGENT, tmp_path, db_path, "pipe") == (
            "network",
            "oauth_session",
        )

        # The switch denied: the pack's grant no longer counts.
        monkeypatch.setenv("ARTALIZED_SANDBOX_OAUTH_SESSION", "denied")
        assert granted_capability_summary(NodeType.AGENT, tmp_path, db_path, "pipe") == ("network",)

    def test_logic_node_grants_oauth_session_when_setting_and_grant_both_pass(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.delenv("ARTALIZED_SANDBOX_OAUTH_SESSION", raising=False)
        artalized_dir = tmp_path / ".artalized"
        artalized_dir.mkdir(parents=True, exist_ok=True)
        (artalized_dir / "server.local.json").write_text(
            json.dumps({"sandbox_oauth_session": "granted"})
        )
        db_path = tmp_path / "state.db"
        _seed_grant_db(db_path, "pipe", "", "oauth_session")

        assert granted_capability_summary(NodeType.AGENT_ROUTER, tmp_path, db_path, "pipe") == (
            "network",
            "oauth_session",
        )


@pytest.mark.parametrize("granted_pack", ["acme/tools", "acme/other"])
def test_summary_agrees_with_the_real_grant_on_the_registered_row(
    tmp_path, monkeypatch, granted_pack
):
    """REQ-SECURITY-008 AC-003: same resolution for summary and grant."""
    from artalized_pipeline.runner import _oauth_session_credential_grant

    monkeypatch.delenv("ARTALIZED_SANDBOX_OAUTH_SESSION", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    host_dir = tmp_path / "home" / ".claude"
    host_dir.mkdir(parents=True)
    (host_dir / ".credentials.json").write_text('{"claudeAiOauth": {}}')
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()
    (artalized_dir / "server.local.json").write_text(
        json.dumps({"sandbox_oauth_session": "granted"})
    )
    db_path = tmp_path / "state.db"
    run_id = "summary-agreement-run"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("CREATE TABLE pipelines (id TEXT PRIMARY KEY, pack TEXT, workspace_path TEXT)")
        conn.execute(
            "CREATE TABLE runs (id TEXT PRIMARY KEY, pipeline_id TEXT, parent_run_id TEXT)"
        )
        conn.execute(
            "CREATE TABLE pack_capability_grants (pack TEXT NOT NULL, "
            "capability TEXT NOT NULL, granted_at TEXT NOT NULL)"
        )
        conn.execute(
            "INSERT INTO pipelines VALUES ('registered', 'acme/tools', ?)",
            (str(tmp_path.resolve()),),
        )
        conn.execute("INSERT INTO runs VALUES (?, 'registered', NULL)", (run_id,))
        conn.execute(
            "INSERT INTO pack_capability_grants VALUES (?, 'oauth_session', 'x')",
            (granted_pack,),
        )
        conn.commit()
    finally:
        conn.close()

    try:
        summary = granted_capability_summary(
            NodeType.AGENT, tmp_path, db_path, "yaml-id", run_id=run_id
        )
        grant = _oauth_session_credential_grant(
            "claude", run_id, "yaml-id", db_path, tmp_path, tmp_path
        )
    finally:
        from artalized_pipeline.runner import cleanup_run_home_dirs

        cleanup_run_home_dirs(run_id)

    assert ("oauth_session" in summary) == ("CLAUDE_CONFIG_DIR" in grant)
    assert ("oauth_session" in summary) == (granted_pack == "acme/tools")
