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

"""SQLite-backed storage for publishers and catalog entries.

A store of its own, deliberately: `~/.artalized/state.db` is pipeline run
state, and the catalog is a different concern entirely (a public discovery
index, not a workspace's execution history), so it never shares that file
(Single Source of Truth per Concern). Default location is
`~/.artalized/catalog.db`, overridable so tests and multi-instance local runs
never collide.
"""

import hashlib
import secrets
import sqlite3
import uuid
from datetime import UTC, datetime
from pathlib import Path

from artalized_pipeline.pack_sources import parse_origin
from artalized_pipeline.publisher_signing import PublisherSignature

from .entries import AbuseReport, CatalogEntry, Submission, origin_as_wire
from .similarity import is_confusable_name

DEFAULT_DB_PATH = Path.home() / ".artalized" / "catalog.db"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS publishers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT,
    token_salt TEXT NOT NULL,
    token_hash TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS entries (
    id TEXT PRIMARY KEY,
    publisher_id TEXT NOT NULL REFERENCES publishers(id),
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    origin_kind TEXT NOT NULL,
    origin_url TEXT NOT NULL,
    origin_pin TEXT NOT NULL,
    supported_artalized_version TEXT NOT NULL,
    version TEXT NOT NULL DEFAULT '',
    download_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (publisher_id, kind, name, version)
);

CREATE TABLE IF NOT EXISTS abuse_reports (
    id TEXT PRIMARY KEY,
    entry_id TEXT NOT NULL REFERENCES entries(id),
    reporter TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""

# Entry lifecycle states (REQ-PLATFORM-038 AC-002). "removed" rows are kept
# (not deleted) for an operator's audit trail, but are filtered out of every
# consumer-facing read path -- see `CatalogStore.get_entry` / `search_entries`.
_ENTRY_STATUS_ACTIVE = "active"
_ENTRY_STATUS_SUSPENDED = "suspended"
_ENTRY_STATUS_REMOVED = "removed"


class PublisherRegistrationError(ValueError):
    """Raised when a publisher registration request is malformed."""


class AuthenticationError(ValueError):
    """Raised when a submission's bearer token does not resolve to a publisher."""


class EntryNotFoundError(KeyError):
    """Raised when a lookup names an entry id that does not exist (or is removed)."""


class PublisherNotFoundError(KeyError):
    """Raised when a moderator action names a publisher id that does not exist."""


class ConfusableNameError(ValueError):
    """Raised when a new entry's name is confusably similar to an existing one.

    Carries the colliding entry so the caller can report which existing
    listing the submission collided with (REQ-PLATFORM-038 AC-003).
    """

    def __init__(self, candidate_name: str, colliding_entry: CatalogEntry) -> None:
        super().__init__(
            f"'{candidate_name}' is confusably similar to the existing entry "
            f"'{colliding_entry.name}' (id={colliding_entry.id}, publisher="
            f"{colliding_entry.publisher_name!r}); choose a more distinct name"
        )
        self.candidate_name = candidate_name
        self.colliding_entry = colliding_entry


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _hash_token(token: str, salt: str) -> str:
    return hashlib.sha256(f"{salt}{token}".encode()).hexdigest()


def _row_to_entry(row: sqlite3.Row, publisher_name: str) -> CatalogEntry:
    origin_payload: dict
    if row["origin_kind"] == "artifact":
        origin_payload = {"origin": row["origin_url"], "sha256": row["origin_pin"]}
    else:
        origin_payload = {"git": row["origin_url"], "ref": row["origin_pin"]}
    signature_publisher = row["signature_publisher"]
    signature_signature = row["signature_signature"]
    declared_signature = (
        PublisherSignature(publisher=signature_publisher, signature=signature_signature)
        if signature_publisher is not None and signature_signature is not None
        else None
    )
    return CatalogEntry(
        id=row["id"],
        kind=row["kind"],
        name=row["name"],
        description=row["description"],
        publisher_id=row["publisher_id"],
        publisher_name=publisher_name,
        origin=parse_origin(origin_payload),
        supported_artalized_version=row["supported_artalized_version"],
        download_count=row["download_count"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        status=row["status"],
        declared_signature=declared_signature,
        version=row["version"],
    )


def _row_to_report(row: sqlite3.Row) -> AbuseReport:
    return AbuseReport(
        id=row["id"],
        entry_id=row["entry_id"],
        reporter=row["reporter"],
        reason=row["reason"],
        created_at=row["created_at"],
    )


class CatalogStore:
    """Owns the SQLite connection and every read/write the catalog performs.

    One connection per store instance, opened once and reused -- the catalog
    server is single-process (see `api.serve_forever`), so no pooling is
    needed. `check_same_thread=False` because the HTTP server dispatches each
    request on a worker thread; every write path below is a single statement
    or wrapped in one transaction, so concurrent callers serialize through
    SQLite's own locking rather than racing each other.
    """

    def __init__(self, db_path: Path = DEFAULT_DB_PATH) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._conn:
            self._conn.executescript(_SCHEMA)
        self._migrate()

    def _migrate(self) -> None:
        """Add columns introduced after the initial schema to a pre-existing database.

        ``CREATE TABLE IF NOT EXISTS`` in `_SCHEMA` only creates a table that
        does not exist yet -- it does nothing for a column added to a table
        that already exists on disk. ``entries.status`` (AC-002: suspend/
        remove) is one such column; this keeps an existing
        `~/.artalized/catalog.db` from before this change working without a
        schema wipe.
        """
        columns = {row["name"] for row in self._conn.execute("PRAGMA table_info(entries)")}
        if "status" not in columns:
            with self._conn:
                self._conn.execute(
                    f"ALTER TABLE entries ADD COLUMN status TEXT NOT NULL "
                    f"DEFAULT '{_ENTRY_STATUS_ACTIVE}'"
                )
        # `signature_publisher` / `signature_signature` (REQ-SECURITY-005): a
        # declared-but-unverified publisher signature, carried alongside the
        # origin. Both nullable and added together -- an entry submitted
        # before this change simply has neither, read back as "no signature
        # declared" rather than a malformed row.
        if "signature_publisher" not in columns:
            with self._conn:
                self._conn.execute("ALTER TABLE entries ADD COLUMN signature_publisher TEXT")
                self._conn.execute("ALTER TABLE entries ADD COLUMN signature_signature TEXT")
        if "version" not in columns:
            self._rebuild_entries_keyed_by_version()

    def _rebuild_entries_keyed_by_version(self) -> None:
        """Re-create ``entries`` so its uniqueness key includes ``version`` (REQ-CLI-036).

        SQLite cannot alter a table-level ``UNIQUE`` constraint, so a database
        written before versions were carried is rebuilt: every existing row is
        copied across as an unversioned (``''``) record, keeping its id, so
        abuse reports and downloads that point at it stay valid.
        """
        columns = (
            "id, publisher_id, kind, name, description, origin_kind, origin_url, "
            "origin_pin, supported_artalized_version, download_count, created_at, "
            "updated_at, status, signature_publisher, signature_signature"
        )
        with self._conn:
            self._conn.execute("BEGIN")
            self._conn.execute(
                "CREATE TABLE entries_versioned ("
                "id TEXT PRIMARY KEY, "
                "publisher_id TEXT NOT NULL REFERENCES publishers(id), "
                "kind TEXT NOT NULL, name TEXT NOT NULL, description TEXT NOT NULL, "
                "origin_kind TEXT NOT NULL, origin_url TEXT NOT NULL, origin_pin TEXT NOT NULL, "
                "supported_artalized_version TEXT NOT NULL, "
                "version TEXT NOT NULL DEFAULT '', "
                "download_count INTEGER NOT NULL DEFAULT 0, "
                "created_at TEXT NOT NULL, updated_at TEXT NOT NULL, "
                f"status TEXT NOT NULL DEFAULT '{_ENTRY_STATUS_ACTIVE}', "
                "signature_publisher TEXT, signature_signature TEXT, "
                "UNIQUE (publisher_id, kind, name, version))"
            )
            self._conn.execute(
                f"INSERT INTO entries_versioned ({columns}) SELECT {columns} FROM entries"
            )
            self._conn.execute("DROP TABLE entries")
            self._conn.execute("ALTER TABLE entries_versioned RENAME TO entries")

    def close(self) -> None:
        self._conn.close()

    # -- Publishers ----------------------------------------------------

    def register_publisher(self, name: str, email: str | None) -> tuple[str, str]:
        """Self-service publisher registration. Returns (publisher_id, plaintext_token).

        The token is shown exactly once here and never again: only its salted
        hash is stored, matching how the server treats bearer credentials
        elsewhere in the platform.
        """
        if not isinstance(name, str) or not name.strip():
            raise PublisherRegistrationError("'name' must be a non-empty string")
        publisher_id = uuid.uuid4().hex
        token = secrets.token_hex(32)
        salt = secrets.token_hex(16)
        with self._conn:
            self._conn.execute(
                "INSERT INTO publishers (id, name, email, token_salt, token_hash, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (publisher_id, name.strip(), email, salt, _hash_token(token, salt), _now()),
            )
        return publisher_id, token

    def authenticate(self, token: str) -> tuple[str, str]:
        """Resolve a bearer token to (publisher_id, publisher_name).

        Every row is checked against the presented token's hash under that
        row's own salt -- the store holds no plaintext token to index by, by
        design, so authentication is O(publishers) rather than O(1). That
        trade is deliberate for a self-service discovery index at this scale;
        it is the same reasoning a small credential table anywhere makes.
        """
        rows = self._conn.execute("SELECT id, name, token_salt, token_hash FROM publishers")
        for row in rows:
            if secrets.compare_digest(_hash_token(token, row["token_salt"]), row["token_hash"]):
                return row["id"], row["name"]
        raise AuthenticationError("token does not match a registered publisher")

    def reset_publisher_token(self, publisher_id: str) -> str:
        """Issue a fresh bearer token for *publisher_id*, invalidating the old one.

        A moderator-only action (REQ-PLATFORM-038 AC-005: compromised-account
        recovery). This never reads or checks the old token -- only the
        already-public `publisher_id` and the caller's own moderator
        credential (enforced by `api._authenticate_moderator`) -- so recovery
        needs no cooperation from whoever holds the compromised token. The old
        token stops authenticating the instant this call returns, because
        `authenticate` only ever matches against the row's current hash.
        """
        token = secrets.token_hex(32)
        salt = secrets.token_hex(16)
        with self._conn:
            cursor = self._conn.execute(
                "UPDATE publishers SET token_salt = ?, token_hash = ? WHERE id = ?",
                (salt, _hash_token(token, salt), publisher_id),
            )
            if cursor.rowcount == 0:
                raise PublisherNotFoundError(publisher_id)
        return token

    # -- Entries ---------------------------------------------------------

    def upsert_entry(self, publisher_id: str, publisher_name: str, submission: Submission) -> CatalogEntry:
        """Create a new entry record or update an existing one in place.

        Keyed by (publisher_id, kind, name, version): a publisher publishing a
        new version of a pack adds a record for it, while resubmitting an
        existing version replaces that version's record in place (REQ-CLI-036).
        A submission without a version keys as version ``''``, so it still
        updates the one unversioned record in place, as before versions were
        carried. A *new* (publisher_id, kind, name, version) combination is first
        checked against every other publisher's entries -- regardless of kind
        -- for a confusably similar name (AC-003, which draws no kind
        distinction: a pack and an addon sharing a confusable name is exactly
        the impersonation the AC targets) -- a publisher's own republish
        never reaches that check, since it takes the update-in-place branch
        below.
        """
        origin_wire = origin_as_wire(submission.origin)
        origin_kind = "artifact" if "origin" in origin_wire else "git"
        origin_url = origin_wire.get("origin") or origin_wire.get("git")
        origin_pin = origin_wire.get("sha256") or origin_wire.get("ref")
        signature_publisher = (
            submission.declared_signature.publisher
            if submission.declared_signature is not None
            else None
        )
        signature_signature = (
            submission.declared_signature.signature
            if submission.declared_signature is not None
            else None
        )
        now = _now()
        with self._conn:
            existing = self._conn.execute(
                "SELECT id, created_at FROM entries "
                "WHERE publisher_id = ? AND kind = ? AND name = ? AND version = ?",
                (publisher_id, submission.kind, submission.name, submission.version),
            ).fetchone()
            if existing is None:
                collision = self._find_confusable_entry(
                    submission.name, exclude_publisher_id=publisher_id
                )
                if collision is not None:
                    raise ConfusableNameError(submission.name, collision)
                status = self._moderated_status(publisher_id, submission.kind, submission.name)
                entry_id = uuid.uuid4().hex
                created_at = now
                self._conn.execute(
                    "INSERT INTO entries (id, publisher_id, kind, name, description, "
                    "origin_kind, origin_url, origin_pin, supported_artalized_version, "
                    "version, signature_publisher, signature_signature, "
                    "download_count, status, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
                    (
                        entry_id,
                        publisher_id,
                        submission.kind,
                        submission.name,
                        submission.description,
                        origin_kind,
                        origin_url,
                        origin_pin,
                        submission.supported_artalized_version,
                        submission.version,
                        signature_publisher,
                        signature_signature,
                        status,
                        created_at,
                        now,
                    ),
                )
            else:
                entry_id = existing["id"]
                created_at = existing["created_at"]
                self._conn.execute(
                    "UPDATE entries SET description = ?, origin_kind = ?, origin_url = ?, "
                    "origin_pin = ?, supported_artalized_version = ?, "
                    "signature_publisher = ?, signature_signature = ?, updated_at = ? "
                    "WHERE id = ?",
                    (
                        submission.description,
                        origin_kind,
                        origin_url,
                        origin_pin,
                        submission.supported_artalized_version,
                        signature_publisher,
                        signature_signature,
                        now,
                        entry_id,
                    ),
                )
        # The submitting publisher sees their own entry's true state (including
        # "removed", should a moderator have removed it) -- discovery-surface
        # filtering only applies to the public read paths below.
        return self._get_entry_including_removed(entry_id)

    def _moderated_status(self, publisher_id: str, kind: str, name: str) -> str:
        """The status a new version of this publisher's *name* starts with.

        A moderator acts on what is listed under a name, so a new version keeps the strictest
        status of the versions before it. Otherwise a publisher could list a removed pack again
        by raising its version.
        """
        rows = self._conn.execute(
            "SELECT DISTINCT status FROM entries WHERE publisher_id = ? AND kind = ? AND name = ?",
            (publisher_id, kind, name),
        ).fetchall()
        statuses = {row["status"] for row in rows}
        return next(
            (
                status
                for status in (_ENTRY_STATUS_REMOVED, _ENTRY_STATUS_SUSPENDED)
                if status in statuses
            ),
            _ENTRY_STATUS_ACTIVE,
        )

    def _find_confusable_entry(self, name: str, exclude_publisher_id: str) -> CatalogEntry | None:
        """The first other-publisher entry whose name confuses with *name*, if any.

        Compares against every other publisher's entries regardless of kind
        -- AC-003 draws no kind distinction ('a new entry whose name is
        confusably similar to an existing entry's'), so a pack named
        'branch0ps' is refused when an addon named 'branch-ops' already
        exists, and vice versa. Scoped to `exclude_publisher_id`'s own entries
        excluded -- a publisher naming two of their own entries similarly is
        not the impersonation AC-003 targets -- and to non-removed entries,
        since a removed listing is no longer live to be confused with.
        """
        rows = self._conn.execute(
            "SELECT entries.*, publishers.name AS publisher_name FROM entries "
            "JOIN publishers ON publishers.id = entries.publisher_id "
            "WHERE entries.publisher_id != ? AND entries.status != ?",
            (exclude_publisher_id, _ENTRY_STATUS_REMOVED),
        ).fetchall()
        for row in rows:
            if is_confusable_name(name, row["name"]):
                return _row_to_entry(row, row["publisher_name"])
        return None

    def get_entry(self, entry_id: str) -> CatalogEntry:
        """Look up an entry for the public discovery surface.

        A `removed` entry (AC-002) behaves as if it never existed here --
        discovery is the only thing a takedown affects, so this is where that
        effect is enforced.
        """
        entry = self._get_entry_including_removed(entry_id)
        if entry.status == _ENTRY_STATUS_REMOVED:
            raise EntryNotFoundError(entry_id)
        return entry

    def _get_entry_including_removed(self, entry_id: str) -> CatalogEntry:
        row = self._conn.execute(
            "SELECT entries.*, publishers.name AS publisher_name FROM entries "
            "JOIN publishers ON publishers.id = entries.publisher_id WHERE entries.id = ?",
            (entry_id,),
        ).fetchone()
        if row is None:
            raise EntryNotFoundError(entry_id)
        return _row_to_entry(row, row["publisher_name"])

    def search_entries(self, query: str | None, kind: str | None) -> list[CatalogEntry]:
        """Search catalog entries by a case-insensitive substring of name or description.

        An empty/absent query lists everything, so a bare 'browse the catalog'
        request needs no query term. Results are ordered by name (then publication
        order) for a stable, predictable listing; one record is returned per
        published version. A `removed` entry is always excluded (AC-002); a
        `suspended` one stays listed, carrying its `status` in the wire form,
        per the spec's recorded default.
        """
        sql = (
            "SELECT entries.*, publishers.name AS publisher_name FROM entries "
            "JOIN publishers ON publishers.id = entries.publisher_id "
            "WHERE entries.status != ?"
        )
        params: list[str] = [_ENTRY_STATUS_REMOVED]
        if query:
            sql += " AND (LOWER(entries.name) LIKE ? OR LOWER(entries.description) LIKE ?)"
            like = f"%{query.strip().lower()}%"
            params.extend([like, like])
        if kind:
            sql += " AND entries.kind = ?"
            params.append(kind)
        sql += " ORDER BY entries.name ASC, entries.created_at ASC"
        rows = self._conn.execute(sql, params).fetchall()
        return [_row_to_entry(row, row["publisher_name"]) for row in rows]

    def record_download(self, entry_id: str) -> CatalogEntry:
        """Increment an entry's voluntary download-count signal. See `entries.CatalogEntry`."""
        with self._conn:
            cursor = self._conn.execute(
                "UPDATE entries SET download_count = download_count + 1 WHERE id = ?",
                (entry_id,),
            )
            if cursor.rowcount == 0:
                raise EntryNotFoundError(entry_id)
        return self.get_entry(entry_id)

    def suspend_entry(self, entry_id: str) -> CatalogEntry:
        """Moderator action: mark an entry suspended (REQ-PLATFORM-038 AC-002).

        Stays visible in search, carrying `status: "suspended"` -- the spec's
        recorded default is transparency over silent disappearance.
        """
        return self._set_entry_status(entry_id, _ENTRY_STATUS_SUSPENDED)

    def remove_entry(self, entry_id: str) -> CatalogEntry:
        """Moderator action: mark an entry removed (REQ-PLATFORM-038 AC-002).

        Excluded from `get_entry` and `search_entries` from this point on; the
        row itself is retained for an operator's audit trail rather than
        deleted.
        """
        return self._set_entry_status(entry_id, _ENTRY_STATUS_REMOVED)

    def _set_entry_status(self, entry_id: str, status: str) -> CatalogEntry:
        with self._conn:
            cursor = self._conn.execute(
                "UPDATE entries SET status = ?, updated_at = ? WHERE id = ?",
                (status, _now(), entry_id),
            )
            if cursor.rowcount == 0:
                raise EntryNotFoundError(entry_id)
        return self._get_entry_including_removed(entry_id)

    # -- Abuse reports -----------------------------------------------------

    def _entry_exists(self, entry_id: str) -> bool:
        """True for a live (non-removed) entry id -- matches `get_entry`'s visibility."""
        row = self._conn.execute(
            "SELECT 1 FROM entries WHERE id = ? AND status != ?",
            (entry_id, _ENTRY_STATUS_REMOVED),
        ).fetchone()
        return row is not None

    def create_report(self, entry_id: str, reporter: str, reason: str) -> AbuseReport:
        """File an abuse report against *entry_id* (REQ-PLATFORM-038 AC-001).

        Requires no publisher credential -- the caller identifies only the
        entry, themselves as reporter, and a reason, matching AC-001's "any
        consumer... without needing a publisher account". Works against a
        suspended entry too (still relevant to review); raises
        `EntryNotFoundError` for an id that never existed or was removed,
        since a removed listing has nothing left to act on.
        """
        if not self._entry_exists(entry_id):
            raise EntryNotFoundError(entry_id)
        report_id = uuid.uuid4().hex
        now = _now()
        with self._conn:
            self._conn.execute(
                "INSERT INTO abuse_reports (id, entry_id, reporter, reason, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (report_id, entry_id, reporter, reason, now),
            )
        return AbuseReport(id=report_id, entry_id=entry_id, reporter=reporter, reason=reason, created_at=now)

    def list_reports(self, entry_id: str | None = None) -> list[AbuseReport]:
        """Moderator-facing listing of filed abuse reports, oldest first."""
        sql = "SELECT * FROM abuse_reports"
        params: list[str] = []
        if entry_id:
            sql += " WHERE entry_id = ?"
            params.append(entry_id)
        sql += " ORDER BY created_at ASC"
        rows = self._conn.execute(sql, params).fetchall()
        return [_row_to_report(row) for row in rows]
