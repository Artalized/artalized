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
import secrets
import sqlite3
import threading
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol

from google.auth import exceptions as google_auth_exceptions
from google.auth.transport import requests as google_requests
from google.oauth2 import id_token as google_id_token

from .accounts import AccountSignIns, normalized_email
from .shared_connection import SharedConnectionStore

# The Google OAuth client of the Artalized client (`_googleClientId` in its `lib/src/app.dart`).
# A client id is public; it names the app a sign-in was made for.
ARTALIZED_GOOGLE_CLIENT_ID = (
    "864021353459-psq42uqr6k3at8odjin1qke1fenacv28.apps.googleusercontent.com"
)


class TokenVerifier(Protocol):
    def verify(self, id_token: str) -> "VerifiedIdentity": ...


@dataclass(frozen=True)
class VerifiedIdentity:
    user_sub: str
    email: str | None


@dataclass(frozen=True)
class Session:
    token: str
    user_sub: str
    email: str | None


class TokenVerificationError(Exception):
    """Raised when a Google ID token cannot be verified."""


class TokenVerificationUnreachableError(TokenVerificationError):
    """Raised when Google's verification endpoint cannot be reached.

    A subclass of `TokenVerificationError` so any existing `except
    TokenVerificationError` guard still catches it; callers that need to tell
    "unreachable" apart from "verification actually failed" (offline, DNS
    failure, or any other transport error -- AC-003) catch this subtype first
    and surface a structured, distinct `auth_error` instead of the generic
    verification-failure message.
    """


class GoogleTokenVerifier:
    """Verifies Google ID tokens using google-auth's reference implementation.

    A token names the app it was issued for: its audience, a Google client ID. Only tokens
    for one of `client_ids` are accepted. Without that check any other app that a person
    signs in to with Google could use the token it received to sign in here as that person,
    so there is no way to switch the check off.
    """

    def __init__(self, client_ids: Sequence[str] = (ARTALIZED_GOOGLE_CLIENT_ID,)) -> None:
        accepted = [client_id.strip() for client_id in client_ids]
        if not accepted or not all(accepted):
            raise ValueError("at least one Google client ID is needed, and none may be empty")
        self._client_ids = accepted
        self._request = google_requests.Request()

    def verify(self, token: str) -> VerifiedIdentity:
        try:
            payload = google_id_token.verify_oauth2_token(token, self._request, self._client_ids)
        except google_auth_exceptions.TransportError as exc:
            # Network/DNS failure reaching Google's certs endpoint -- distinct
            # from a bad/expired token, which raises `ValueError` below.
            raise TokenVerificationUnreachableError(
                f"could not reach the Google token-verification endpoint: {exc}"
            ) from exc
        except ValueError as exc:
            raise TokenVerificationError(str(exc)) from exc
        sub = payload.get("sub")
        if not isinstance(sub, str) or not sub:
            raise TokenVerificationError("Verified token missing required 'sub' claim")
        # The account allowlist trusts the address, so Google must have verified that it is theirs.
        email = payload.get("email") if payload.get("email_verified") is True else None
        if not isinstance(email, str):
            email = None
        return VerifiedIdentity(user_sub=sub, email=email)


class DevIdentityFixtureError(Exception):
    """Raised when a dev identity fixture file cannot be loaded or is invalid."""


# Minimum identities a dev fixture must declare. The governance surface this
# credential path exists to make exercisable -- allowlisting an add-on, granting
# it, revoking it, withdrawing it -- always involves an owner acting on a
# *different* principal, so a single-identity fixture can never demonstrate it.
# Refusing it at startup keeps the guarantee structural rather than aspirational.
_MINIMUM_DEV_IDENTITIES = 2


class DevIdentityVerifier:
    """Dev-only `TokenVerifier` minting identities from a local fixture file.

    Exists so the multi-identity surfaces of the server -- above all governed
    add-on access, which needs one owner identity and one add-on identity at the
    same time -- can be exercised by a developer, by CI and by the sign-off demo.
    Verifying against Google is the only production credential path, and it makes
    those surfaces reachable solely to an operator holding two real Google
    accounts, which is to say unreachable in any environment that can be stood up
    on demand.

    A fixture token is not a credential in any meaningful sense: it is a bare
    string the fixture maps to an identity. The containment is therefore entirely
    in how the verifier is selected -- an explicit `--dev-identities` startup
    flag, refused on a non-loopback bind and refused alongside `--no-auth` -- and
    in `server.info` reporting its presence, so a client can refuse to trust a
    server that is running this way. It is never selected by configuration file
    or environment, so it cannot be switched on except by a deliberate operator
    typing it on a command line.
    """

    def __init__(self, identities: dict[str, VerifiedIdentity]) -> None:
        self._identities = dict(identities)

    def verify(self, token: str) -> VerifiedIdentity:
        identity = self._identities.get(token)
        if identity is None:
            raise TokenVerificationError(
                "unknown dev identity token: the fixture this server was started "
                "with declares no identity for it"
            )
        return identity

    @property
    def emails(self) -> tuple[str, ...]:
        """The email claims this fixture can present, in declaration order."""
        return tuple(
            identity.email for identity in self._identities.values() if identity.email is not None
        )

    def __len__(self) -> int:
        return len(self._identities)


def _require_field(entry: dict, key: str, index: int) -> str:
    value = entry.get(key)
    if not isinstance(value, str) or not value:
        raise DevIdentityFixtureError(f"identity #{index} must carry a non-empty string {key!r}")
    return value


def _parse_dev_identity_entries(entries: object) -> dict[str, VerifiedIdentity]:
    """Build the token -> identity map, rejecting any ambiguity outright."""
    if not isinstance(entries, list) or not entries:
        raise DevIdentityFixtureError("'identities' must be a non-empty list")
    identities: dict[str, VerifiedIdentity] = {}
    seen_emails: set[str] = set()
    for index, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict):
            raise DevIdentityFixtureError(f"identity #{index} must be an object")
        token = _require_field(entry, "token", index)
        sub = _require_field(entry, "sub", index)
        email = _require_field(entry, "email", index)
        if token in identities:
            raise DevIdentityFixtureError(f"duplicate token {token!r}")
        if email in seen_emails:
            raise DevIdentityFixtureError(f"duplicate email {email!r}")
        seen_emails.add(email)
        identities[token] = VerifiedIdentity(user_sub=sub, email=email)
    if len(identities) < _MINIMUM_DEV_IDENTITIES:
        raise DevIdentityFixtureError(
            f"at least {_MINIMUM_DEV_IDENTITIES} distinct identities are required "
            "(an owner and an add-on); a single-identity fixture cannot exercise "
            "the governed add-on surface"
        )
    return identities


def load_dev_identities(path: Path) -> DevIdentityVerifier:
    """Load a dev identity fixture, failing fast on anything malformed.

    Fixture shape:

        {"identities": [{"token": "...", "sub": "...", "email": "..."}, ...]}
    """
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise DevIdentityFixtureError(f"{path}: {exc.strerror or exc}") from exc
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise DevIdentityFixtureError(f"{path}: invalid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise DevIdentityFixtureError(f"{path}: top level must be a JSON object")
    try:
        identities = _parse_dev_identity_entries(data.get("identities"))
    except DevIdentityFixtureError as exc:
        raise DevIdentityFixtureError(f"{path}: {exc}") from exc
    return DevIdentityVerifier(identities)


class AllowedAccountsFilter:
    """Holds a pre-loaded set of allowed email addresses.

    When no allowlist is configured the `allowed_accounts` parameter on Server
    and WebSocketAPI is `None`; this class is only constructed when a file was
    explicitly provided at startup.
    """

    def __init__(self, emails: frozenset[str]) -> None:
        self._emails = frozenset(normalized_email(email) for email in emails)

    @property
    def emails(self) -> frozenset[str]:
        return self._emails

    def is_allowed(self, email: str | None) -> bool:
        if email is None:
            return False
        return normalized_email(email) in self._emails

    def __len__(self) -> int:
        return len(self._emails)


# Default session TTL: 30 days in seconds.
_DEFAULT_SESSION_TTL_SECONDS = 30 * 24 * 60 * 60

# How long a write waits for the write lock of the database.
_WRITE_TIMEOUT_SECONDS = 5.0

_SESSIONS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS sessions (
    token TEXT PRIMARY KEY,
    user_sub TEXT NOT NULL,
    email TEXT,
    created_at TEXT NOT NULL
);
"""


class SessionStore(SharedConnectionStore):
    """SQLite-backed session store keyed by opaque session token.

    Sessions survive server restarts. A session older than the TTL, counted from
    sign-in, is refused and removed when it is read; `prune_expired()` removes at
    startup the ones nobody reads any more.

    Reads have a connection and a lock of their own. A write holds the store's lock
    while it waits for the write lock of the database, and in WAL mode a reader waits
    for neither, so a read may run on the event loop.
    """

    _not_open_message = "SessionStore is not open"

    def __init__(
        self,
        db_path: Path,
        ttl_seconds: int = _DEFAULT_SESSION_TTL_SECONDS,
    ) -> None:
        super().__init__()
        self._db_path = db_path
        self._ttl_seconds = ttl_seconds
        self._read_conn: sqlite3.Connection | None = None
        self._read_lock = threading.Lock()

    def open(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = self._connect()
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SESSIONS_TABLE_SQL)
        self._conn.commit()
        self._read_conn = self._connect(timeout=0)

    def close(self) -> None:
        with self._read_lock:
            if self._read_conn:
                self._read_conn.close()
                self._read_conn = None
        super().close()

    def _connect(self, timeout: float = _WRITE_TIMEOUT_SECONDS) -> sqlite3.Connection:
        # No statement cache: threads that run the same SQL would share one prepared statement and
        # could be answered with each other's session.
        conn = sqlite3.connect(
            str(self._db_path), timeout=timeout, check_same_thread=False, cached_statements=0
        )
        conn.row_factory = sqlite3.Row
        return conn

    def _require_read_open(self) -> sqlite3.Connection:
        if self._read_conn is None:
            raise RuntimeError(self._not_open_message)
        return self._read_conn

    def create(self, identity: VerifiedIdentity) -> Session:
        with self._writing() as conn:
            token = secrets.token_urlsafe(32)
            now = datetime.now(timezone.utc).isoformat()
            conn.execute(
                "INSERT INTO sessions (token, user_sub, email, created_at) VALUES (?, ?, ?, ?)",
                (token, identity.user_sub, identity.email, now),
            )
        return Session(token=token, user_sub=identity.user_sub, email=identity.email)

    def get(self, token: str) -> Session | None:
        """Return the session of *token*, or ``None`` when it is unknown or expired.

        Never waits for a writer.
        """
        if not _can_be_stored(token):
            return None
        with self._read_lock:
            conn = self._require_read_open()
            rows = conn.execute(
                "SELECT token, user_sub, email, created_at FROM sessions WHERE token = ?",
                (token,),
            ).fetchall()
            if not rows:
                return None
            row = rows[0]
            if row["created_at"] < self._oldest_valid_sign_in():
                self._try_to_remove(conn, token)
                return None
        return Session(token=row["token"], user_sub=row["user_sub"], email=row["email"])

    def emails_by_subject(self, subjects: Iterable[str]) -> dict[str, str]:
        """Return the address each of *subjects* last signed in with, for those that have one."""
        wanted = sorted(set(subjects))
        placeholders = ", ".join("?" for _ in wanted)
        with self._read_lock:
            rows = (
                self._require_read_open()
                .execute(
                    "SELECT user_sub, email FROM sessions WHERE email IS NOT NULL "
                    f"AND user_sub IN ({placeholders}) ORDER BY created_at",
                    wanted,
                )
                .fetchall()
            )
        return {row["user_sub"]: row["email"] for row in rows}

    def _try_to_remove(self, conn: sqlite3.Connection, token: str) -> None:
        """Remove an expired row in one attempt that does not wait.

        A row left behind is refused on every read, and removed by a later read or by
        `prune_expired`.
        """
        try:
            conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
            conn.commit()
        except sqlite3.OperationalError:
            conn.rollback()

    def revoke(self, token: str) -> bool:
        if not _can_be_stored(token):
            return False
        with self._writing() as conn:
            cursor = conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
        return cursor.rowcount > 0

    def revoke_for_subject(self, user_sub: str) -> int:
        """Revoke every session bound to *user_sub*, returning the count.

        Exists for credential revocation: sessions an add-on credential
        established must all die with it, including ones held by connections
        that are not currently open, so no ``resume`` can outlive the
        credential that minted it.
        """
        with self._writing() as conn:
            cursor = conn.execute("DELETE FROM sessions WHERE user_sub = ?", (user_sub,))
        return cursor.rowcount

    def revoke_for_email(self, email: str) -> int:
        """Revoke every session whose email is *email*, returning the count.

        Exists for the withdrawal of an add-on: its identity is the email of all its
        sessions, whether it signed in with its credential or with an account.
        """
        with self._writing() as conn:
            cursor = conn.execute("DELETE FROM sessions WHERE email = ?", (email,))
        return cursor.rowcount

    def revoke_account(self, email: str) -> set[str]:
        """Revoke every session of the account *email*, in any spelling, and return their tokens."""
        with self._writing() as conn:
            rows = conn.execute(
                "DELETE FROM sessions WHERE email = ? COLLATE NOCASE RETURNING token", (email,)
            ).fetchall()
        return {row["token"] for row in rows}

    def sign_ins(self) -> list[AccountSignIns]:
        """Return the sessions that have not expired, counted per person."""
        with self._read_lock:
            rows = (
                self._require_read_open()
                .execute(
                    "SELECT user_sub, email, COUNT(*) AS count, MAX(created_at) AS last "
                    "FROM sessions WHERE created_at >= ? GROUP BY user_sub, email",
                    (self._oldest_valid_sign_in(),),
                )
                .fetchall()
            )
        return [
            AccountSignIns(row["user_sub"], row["email"], row["count"], row["last"]) for row in rows
        ]

    def prune_expired(self) -> int:
        """Remove sessions older than TTL. Returns count of pruned sessions."""
        with self._writing() as conn:
            cursor = conn.execute(
                "DELETE FROM sessions WHERE created_at < ?", (self._oldest_valid_sign_in(),)
            )
        return cursor.rowcount

    def _oldest_valid_sign_in(self) -> str:
        """The `created_at` before which a session has passed its lifetime."""
        return (datetime.now(timezone.utc) - timedelta(seconds=self._ttl_seconds)).isoformat()

    def __len__(self) -> int:
        with self._read_lock:
            conn = self._require_read_open()
            rows = conn.execute("SELECT COUNT(*) FROM sessions").fetchall()
        return rows[0][0]


def _can_be_stored(token: str) -> bool:
    """Whether SQLite can store *token* as text; a lone surrogate has no UTF-8 encoding."""
    try:
        token.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True
