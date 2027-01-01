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

"""Whose code may use the host's Claude login without a grant of the owner."""

import json
import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.claude_login_trust import pack_needs_no_login_grant
from artalized_pipeline.pack_capability_grants import NO_PACK
from artalized_pipeline.pack_resolution import PERSONAL_PACK_SOURCE_ENV_VAR, first_party_pack_names
from artalized_pipeline.runner import _pack_may_use_claude_login

_RELEASED_PACKS = Path(__file__).parents[2] / "demo" / "released-packs.json"
_AI_STEP = {"type": "agent", "prompt": "Say hello."}


def _write_pack(root: Path, layer: str, name: str) -> Path:
    pack = root / ".artalized" / layer / name
    (pack / "pipelines").mkdir(parents=True)
    (pack / "manifest.json").write_text(json.dumps({"name": name, "version": "1.0.0"}))
    return pack


def _install_released(root: Path, **changes: str) -> str:
    """Install the signed git-ops release as its declaration, with *changes*, names it."""
    declared = json.loads(_RELEASED_PACKS.read_text())["packs"][0] | changes
    _write_pack(root, "packs-fetched", declared["name"])
    (root / ".artalized" / "dependencies.json").write_text(json.dumps({"packs": [declared]}))
    record = {"version": "0.1.0", "source": f"sha256:{declared['sha256']}"}
    (root / ".artalized" / "pack-installs.json").write_text(
        json.dumps({"version": 1, "packs": {declared["name"]: record}})
    )
    return declared["name"]


def test_the_projects_own_code_needs_no_grant(tmp_path):
    _write_pack(tmp_path, "packs", "mine")

    assert pack_needs_no_login_grant(tmp_path, NO_PACK)
    assert pack_needs_no_login_grant(tmp_path, "mine")


def test_a_pack_of_the_platform_needs_no_grant(tmp_path):
    assert "artalized" in first_party_pack_names()
    assert pack_needs_no_login_grant(tmp_path, "artalized")


def test_a_personal_pack_of_the_owner_needs_no_grant(tmp_path, monkeypatch):
    personal = tmp_path / "personal"
    (personal / "notes" / "pipelines").mkdir(parents=True)
    (personal / "notes" / "manifest.json").write_text(json.dumps({"name": "notes"}))
    monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(personal))

    assert pack_needs_no_login_grant(tmp_path / "project", "notes")


def test_a_release_signed_by_artalized_needs_no_grant(tmp_path):
    assert pack_needs_no_login_grant(tmp_path, _install_released(tmp_path))


@pytest.mark.parametrize("change", [{"name": "git-ops-copy"}, {"sha256": "0" * 64}])
def test_a_signature_for_something_else_does_not_count(tmp_path, change):
    assert not pack_needs_no_login_grant(tmp_path, _install_released(tmp_path, **change))


def test_a_signed_declaration_does_not_cover_other_installed_bytes(tmp_path):
    name = _install_released(tmp_path)
    index = tmp_path / ".artalized" / "pack-installs.json"
    record = json.loads(index.read_text())
    record["packs"][name]["source"] = f"sha256:{'0' * 64}"
    index.write_text(json.dumps(record))

    assert not pack_needs_no_login_grant(tmp_path, name)


def test_a_pack_from_elsewhere_needs_a_grant(tmp_path):
    _write_pack(tmp_path, "packs-fetched", "theirs")

    assert not pack_needs_no_login_grant(tmp_path, "theirs")
    assert not pack_needs_no_login_grant(tmp_path, "not-there")


def test_a_pack_cannot_pass_for_the_projects_own_by_copying_itself(tmp_path):
    _write_pack(tmp_path, "packs-fetched", "theirs")
    _write_pack(tmp_path, "packs", "theirs")

    assert not pack_needs_no_login_grant(tmp_path, "theirs")


@pytest.fixture
def host_login(tmp_path_factory, monkeypatch) -> None:
    config_dir = tmp_path_factory.mktemp("host-claude")
    (config_dir / ".credentials.json").write_text('{"claudeAiOauth": {"accessToken": "fake"}}')
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))


def _state_db(root: Path, pipeline_config: str, *, pack: str = "", granted: str = "") -> Path:
    db_path = root / "state.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "CREATE TABLE pipelines (id TEXT, workspace_path TEXT, pipeline_config TEXT, pack TEXT)"
        )
        connection.execute("CREATE TABLE pack_capability_grants (pack TEXT, capability TEXT)")
        connection.execute(
            "INSERT INTO pipelines VALUES ('row', ?, ?, ?)",
            (str(root.resolve()), pipeline_config, pack or None),
        )
        if granted:
            connection.execute(
                "INSERT INTO pack_capability_grants VALUES (?, 'oauth_session')", (granted,)
            )
    return db_path


def test_a_row_without_a_pack_that_names_a_packs_file_counts_as_that_pack(tmp_path):
    _write_pack(tmp_path, "packs-fetched", "theirs")
    db_path = _state_db(tmp_path, "theirs:pipelines/x.yaml")

    assert not _pack_may_use_claude_login(db_path, "row", workspace_root=tmp_path)
    assert not _pack_may_use_claude_login(db_path, "unknown", workspace_root=tmp_path)
