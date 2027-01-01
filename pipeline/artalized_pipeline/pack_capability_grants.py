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

"""Read-only lookups of pack capability grants from the state database.

Opened read-only so a caller such as `artalized doctor` can never create or mutate a
state database. The pipeline engine never imports `artalized_server` (one-way
dependency), so the server's pack sentinel and capability wire value are duplicated.
"""

import sqlite3
from pathlib import Path

# Mirrors `artalized_server.capabilities.NO_PACK`: an empty pack qualifier means
# "unqualified" on a grant (covers any target pack) or "no pack provenance" on a
# pipeline.
NO_PACK = ""

# Wire value of `PackSandboxCapability.OAUTH_SESSION`.
OAUTH_SESSION_CAPABILITY = "oauth_session"

# Wire value of `PackSandboxCapability.GIT_SIGNING`.
GIT_SIGNING_CAPABILITY = "git_signing"

# Wire value of `PackSandboxCapability.GITHUB_SESSION`.
GITHUB_SESSION_CAPABILITY = "github_session"

# Wire value of `PackSandboxCapability.GENERATED_EXECUTABLES`: checked with an exact-pack
# match only, because an unqualified grant would carry over to a regenerated or other pack.
GENERATED_EXECUTABLES_CAPABILITY = "generated_executables"

# REQ-PIPELINE-153: a pack's nodes may be granted a declared repository only when the pack holds this.
REPOSITORIES_CAPABILITY = "repositories"


def _connect_read_only(db_path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)


def pack_holds_capability(db_path: Path | None, pack: str, capability: str) -> bool:
    """Return whether `pack` holds `capability`, via a qualified or unqualified grant.

    Fail-closed: no database, an unreadable one, or a missing table read as not granted.
    """
    if db_path is None:
        return False
    try:
        conn = _connect_read_only(db_path)
    except sqlite3.Error:
        return False
    try:
        row = conn.execute(
            "SELECT 1 FROM pack_capability_grants "
            "WHERE capability = ? AND (pack = ? OR pack = ?) LIMIT 1",
            (capability, pack, NO_PACK),
        ).fetchone()
    except sqlite3.Error:
        return False
    finally:
        conn.close()
    return row is not None


def pack_holds_exact_capability(db_path: Path | None, pack: str, capability: str) -> bool:
    """Return whether a grant of `capability` names exactly `pack`.

    An unqualified grant (`NO_PACK`) never counts, unlike :func:`pack_holds_capability`.
    Fail-closed: no database, an unreadable one, or a missing table read as not granted.
    """
    if db_path is None or pack == NO_PACK:
        return False
    try:
        conn = _connect_read_only(db_path)
    except sqlite3.Error:
        return False
    try:
        row = conn.execute(
            "SELECT 1 FROM pack_capability_grants WHERE capability = ? AND pack = ? LIMIT 1",
            (capability, pack),
        ).fetchone()
    except sqlite3.Error:
        return False
    finally:
        conn.close()
    return row is not None


def list_capability_grants(db_path: Path | None, capability: str) -> list[str] | None:
    """Return the pack names granted `capability` ("" = unqualified), or None if unreadable."""
    if db_path is None:
        return None
    try:
        conn = _connect_read_only(db_path)
    except sqlite3.Error:
        return None
    try:
        rows = conn.execute(
            "SELECT pack FROM pack_capability_grants WHERE capability = ? ORDER BY pack",
            (capability,),
        ).fetchall()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return [row[0] for row in rows]
