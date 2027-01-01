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

"""Read-only pack capability grant lookups."""

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.pack_capability_grants import (
    GENERATED_EXECUTABLES_CAPABILITY,
    GIT_SIGNING_CAPABILITY,
    GITHUB_SESSION_CAPABILITY,
    OAUTH_SESSION_CAPABILITY,
    REPOSITORIES_CAPABILITY,
    list_capability_grants,
    pack_holds_capability,
)
from artalized_server.capabilities import PackSandboxCapability


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "state.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE pack_capability_grants (pack TEXT, capability TEXT)")
    conn.commit()
    conn.close()
    return path


def _grant(path: Path, pack: str, capability: str = OAUTH_SESSION_CAPABILITY) -> None:
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO pack_capability_grants VALUES (?, ?)", (pack, capability))
    conn.commit()
    conn.close()


def test_qualified_grant(db_path: Path) -> None:
    _grant(db_path, "alpha")
    assert pack_holds_capability(db_path, "alpha", OAUTH_SESSION_CAPABILITY)


def test_other_pack_grant_does_not_cover(db_path: Path) -> None:
    _grant(db_path, "alpha")
    assert not pack_holds_capability(db_path, "beta", OAUTH_SESSION_CAPABILITY)


def test_unqualified_grant_covers_any_pack(db_path: Path) -> None:
    _grant(db_path, "")
    assert pack_holds_capability(db_path, "beta", OAUTH_SESSION_CAPABILITY)


def test_list_grants(db_path: Path) -> None:
    _grant(db_path, "beta")
    _grant(db_path, "")
    assert list_capability_grants(db_path, OAUTH_SESSION_CAPABILITY) == ["", "beta"]
    assert list_capability_grants(db_path, "other") == []


def test_missing_db_is_not_created(tmp_path: Path) -> None:
    missing = tmp_path / "nope.db"
    assert not pack_holds_capability(missing, "alpha", OAUTH_SESSION_CAPABILITY)
    assert list_capability_grants(missing, OAUTH_SESSION_CAPABILITY) is None
    assert not missing.exists()


def test_none_path() -> None:
    assert not pack_holds_capability(None, "alpha", OAUTH_SESSION_CAPABILITY)
    assert list_capability_grants(None, OAUTH_SESSION_CAPABILITY) is None


def test_db_without_table(tmp_path: Path) -> None:
    path = tmp_path / "empty.db"
    sqlite3.connect(path).close()
    assert not pack_holds_capability(path, "alpha", OAUTH_SESSION_CAPABILITY)
    assert list_capability_grants(path, OAUTH_SESSION_CAPABILITY) is None


def test_git_signing_wire_value() -> None:
    assert GIT_SIGNING_CAPABILITY == "git_signing"


def test_engine_mirror_constants_equal_the_server_vocabulary() -> None:
    """Red step skipped: characterization of the already-agreeing vocabularies.

    The engine mirrors the server's pack capability enum without importing it
    at runtime; this pins the two so a value added to one cannot drift from
    the other. The CLI's tuple is pinned against the same constants in
    ``cli/tests/test_subcommand_pack.py`` (no single environment imports all
    three packages).
    """
    mirrored = {
        OAUTH_SESSION_CAPABILITY,
        GIT_SIGNING_CAPABILITY,
        GITHUB_SESSION_CAPABILITY,
        GENERATED_EXECUTABLES_CAPABILITY,
        REPOSITORIES_CAPABILITY,
    }
    assert mirrored == {capability.value for capability in PackSandboxCapability}


def test_git_signing_qualified_grant(db_path: Path) -> None:
    _grant(db_path, "alpha", GIT_SIGNING_CAPABILITY)
    assert pack_holds_capability(db_path, "alpha", GIT_SIGNING_CAPABILITY)
    assert not pack_holds_capability(db_path, "beta", GIT_SIGNING_CAPABILITY)


def test_git_signing_unqualified_grant_covers_any_pack(db_path: Path) -> None:
    _grant(db_path, "", GIT_SIGNING_CAPABILITY)
    assert pack_holds_capability(db_path, "beta", GIT_SIGNING_CAPABILITY)


def test_git_signing_grant_does_not_imply_oauth_session(db_path: Path) -> None:
    _grant(db_path, "alpha", GIT_SIGNING_CAPABILITY)
    assert not pack_holds_capability(db_path, "alpha", OAUTH_SESSION_CAPABILITY)
