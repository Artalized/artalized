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

"""Content-addressed blob store for large node-history payloads (REQ-SERVER-039 D-4).

A payload at or above the size threshold is written once to
`<state.db dir>/blobs/<sha256[:2]>/<sha256>` and replaced in the database by a
`blob:sha256:<hex>` reference, so identical payloads across executions share a
single file.
"""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import tempfile
from pathlib import Path

BLOB_REFERENCE_PREFIX = "blob:sha256:"
DEFAULT_BLOB_THRESHOLD_BYTES = 65536
_BLOB_REFERENCE_PATTERN = re.compile(r"^blob:sha256:([0-9a-f]{64})$")


def blob_root_for(state_db_path: Path) -> Path:
    """Return the blob directory that sits next to the `state.db` file."""
    return state_db_path.parent / "blobs"


def blob_digest_of(reference: str) -> str | None:
    """Return the hex digest of a `blob:sha256:<hex>` reference, else None."""
    match = _BLOB_REFERENCE_PATTERN.match(reference) if isinstance(reference, str) else None
    return match.group(1) if match else None


HISTORY_BLOB_REFS_DDL = """
    CREATE TABLE IF NOT EXISTS history_blob_refs (
        node_run_id TEXT NOT NULL,
        field       TEXT NOT NULL,
        digest      TEXT NOT NULL,
        PRIMARY KEY (node_run_id, field)
    );
    CREATE INDEX IF NOT EXISTS idx_history_blob_refs_digest
        ON history_blob_refs (digest);
"""
_VARIABLE_OWNER_PREFIX = "run_variable:"


def blob_path(blob_root: Path, digest: str) -> Path:
    """Return the file a blob with *digest* is stored in."""
    return blob_root / digest[:2] / digest


def delete_blob(blob_root: Path, digest: str) -> None:
    """Remove the stored blob for *digest*; a missing blob is not an error."""
    blob_path(blob_root, digest).unlink(missing_ok=True)


def ensure_blob_refs_table(conn: sqlite3.Connection) -> None:
    """Create `history_blob_refs`, the single registry of every blob-stored payload.

    Owners are node-run ids (fields `output`, `output_detail`) or, for node
    input/output variables, `run_variable:<run_id>` with field `<scope>/<key>`.
    """
    conn.executescript(HISTORY_BLOB_REFS_DDL)


def variable_ref_owner(run_id: str) -> str:
    return f"{_VARIABLE_OWNER_PREFIX}{run_id}"


def record_blob_reference(
    conn: sqlite3.Connection, owner: str, field_name: str, stored: str | None
) -> None:
    """Register *stored* as the blob behind (owner, field); drop a stale row when it is inline."""
    digest = blob_digest_of(stored) if stored is not None else None
    if digest is None:
        conn.execute(
            "DELETE FROM history_blob_refs WHERE node_run_id = ? AND field = ?",
            (owner, field_name),
        )
        return
    conn.execute(
        "INSERT OR REPLACE INTO history_blob_refs (node_run_id, field, digest) VALUES (?, ?, ?)",
        (owner, field_name, digest),
    )


def delete_variable_blob_references(
    conn: sqlite3.Connection, run_id: str, scope: str, keys: list[str] | None = None
) -> set[str]:
    """Drop variable references under *scope* (all, or just *keys*); return their digests."""
    owner = variable_ref_owner(run_id)
    prefix = f"{scope}/"
    rows = conn.execute(
        "SELECT field, digest FROM history_blob_refs "
        "WHERE node_run_id = ? AND substr(field, 1, ?) = ?",
        (owner, len(prefix), prefix),
    ).fetchall()
    wanted = None if keys is None else {f"{prefix}{key}" for key in keys}
    dropped = {row[1] for row in rows if wanted is None or row[0] in wanted}
    for field_name, _digest in rows:
        if wanted is None or field_name in wanted:
            conn.execute(
                "DELETE FROM history_blob_refs WHERE node_run_id = ? AND field = ?",
                (owner, field_name),
            )
    return dropped


def _blob_path(blob_root: Path, digest: str) -> Path:
    return blob_path(blob_root, digest)


def store_if_large(blob_root: Path, text: str, threshold_bytes: int) -> str:
    """Return *text* inline when small, else its blob reference after storing it.

    The write is atomic (temp file then rename) and skipped when the blob
    already exists, which is the deduplication.
    """
    payload = text.encode("utf-8")
    if len(payload) < threshold_bytes:
        return text
    digest = hashlib.sha256(payload).hexdigest()
    target = _blob_path(blob_root, digest)
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        file_descriptor, temp_name = tempfile.mkstemp(dir=target.parent)
        try:
            with os.fdopen(file_descriptor, "wb") as handle:
                handle.write(payload)
            os.replace(temp_name, target)
        except BaseException:
            Path(temp_name).unlink(missing_ok=True)
            raise
    return f"{BLOB_REFERENCE_PREFIX}{digest}"


def load(blob_root: Path, reference: str) -> str:
    """Return the text a reference points to; non-references are returned unchanged.

    A reference whose blob file is gone (pruned) is returned unchanged.
    """
    digest = blob_digest_of(reference)
    if digest is None:
        return reference
    path = _blob_path(blob_root, digest)
    try:
        return path.read_text(encoding="utf-8")
    except OSError:
        return reference


def blobs_total_bytes(blob_root: Path) -> int:
    """Return the total size in bytes of every stored blob."""
    if not blob_root.is_dir():
        return 0
    return sum(path.stat().st_size for path in blob_root.rglob("*") if path.is_file())


def resolve_blob_fields(blob_root: Path, row: dict, fields: tuple[str, ...]) -> dict:
    """Replace each blob-reference value among *fields* of *row* with its stored text."""
    for field_name in fields:
        value = row.get(field_name)
        if isinstance(value, str) and blob_digest_of(value) is not None:
            row[field_name] = load(blob_root, value)
    return row


def blob_variable_scope(scope: str) -> bool:
    """True for the node input/output scopes whose values may be stored by reference."""
    return scope.endswith(".input") or scope.endswith(".output")
