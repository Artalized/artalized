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

"""What a pack asks the owner for, and which run is held back until it was all allowed."""

import json
import sqlite3
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.pack_permissions import (
    MissingPackPermissions,
    PackPermission,
    missing_permissions_for_run,
    pack_permissions,
)

_AI_STEP = {"type": "agent", "prompt": "Say hello."}
_GITHUB_STEP = {
    "type": "script",
    "script": "true",
    "capabilities": {"credentials": ["GH_TOKEN"]},
}
_CALLS_THEIRS = {"call": {"type": "pipeline", "pipeline": "theirs:child"}}


@pytest.fixture(autouse=True)
def _no_api_key(monkeypatch):
    for name in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"):
        monkeypatch.delenv(name, raising=False)


def _install(root: Path, name: str, nodes: dict, layer: str = "packs-fetched") -> Path:
    """Install the pack *name* with one pipeline, `child`, of *nodes*."""
    pack = root / ".artalized" / layer / name
    (pack / "pipelines").mkdir(parents=True)
    (pack / "manifest.json").write_text(
        json.dumps({"name": name, "version": "1.0.0", "ai_tool": "claude"})
    )
    path = pack / "pipelines" / "child.yaml"
    path.write_text(yaml.dump({"pipeline": {"id": "child", "nodes": nodes}}))
    return path


def _grants(root: Path, *grants: tuple[str, str]) -> Path:
    db_path = root / "state.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE pack_capability_grants (pack TEXT, capability TEXT)")
        connection.executemany("INSERT INTO pack_capability_grants VALUES (?, ?)", grants)
    return db_path


def test_every_permission_of_a_pack_is_reported_with_its_state(tmp_path):
    _install(tmp_path, "theirs", {"ask": _AI_STEP, "push": _GITHUB_STEP})
    db_path = _grants(tmp_path, ("theirs", "github_session"))

    assert pack_permissions(tmp_path, "theirs", db_path) == (
        PackPermission("github_session", granted=True),
        PackPermission("oauth_session", granted=False),
    )


def test_a_called_pipeline_counts_for_the_pack_that_calls_it(tmp_path):
    _install(tmp_path, "theirs", {"ask": _AI_STEP})
    _install(tmp_path, "caller", _CALLS_THEIRS)

    assert pack_permissions(tmp_path, "caller", None) == (PackPermission("oauth_session", False),)


def test_an_api_key_needs_no_login(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "placeholder")
    _install(tmp_path, "theirs", {"ask": _AI_STEP})

    assert pack_permissions(tmp_path, "theirs", None) == ()


def test_an_unreadable_pipeline_asks_for_nothing(tmp_path):
    path = _install(tmp_path, "theirs", {"ask": _AI_STEP})
    path.write_text("pipeline: [")

    assert pack_permissions(tmp_path, "theirs", None) == ()


class TestARunIsHeldBack:
    def test_until_its_pack_holds_all_permissions(self, tmp_path):
        path = _install(tmp_path, "theirs", {"ask": _AI_STEP, "push": _GITHUB_STEP})

        assert missing_permissions_for_run(tmp_path, path, None) == MissingPackPermissions(
            "theirs", ("github_session", "oauth_session")
        )
        db_path = _grants(tmp_path, ("theirs", "github_session"), ("theirs", "oauth_session"))
        assert missing_permissions_for_run(tmp_path, path, db_path) is None

    def test_also_for_a_step_free_of_permissions_in_the_same_pack(self, tmp_path):
        path = _install(tmp_path, "theirs", {"ask": _AI_STEP})
        plain = path.with_name("plain.yaml")
        plain.write_text(
            yaml.dump(
                {"pipeline": {"id": "plain", "nodes": {"x": {"type": "script", "script": "true"}}}}
            )
        )

        assert missing_permissions_for_run(tmp_path, plain, None) == MissingPackPermissions(
            "theirs", ("oauth_session",)
        )

    def test_when_a_pipeline_of_the_project_calls_the_pack(self, tmp_path):
        _install(tmp_path, "theirs", {"ask": _AI_STEP})
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(_CALLS_THEIRS))

        missing = missing_permissions_for_run(tmp_path, path, None)

        assert missing == MissingPackPermissions("theirs", ("oauth_session",))

    def test_but_never_for_the_projects_own_steps(self, tmp_path):
        path = h.write_pipeline(tmp_path, h.minimal_pipeline({"ask": _AI_STEP}))
        own = _install(tmp_path, "mine", {"ask": _AI_STEP}, layer="packs")

        assert missing_permissions_for_run(tmp_path, path, None) is None
        assert missing_permissions_for_run(tmp_path, own, None) is None
