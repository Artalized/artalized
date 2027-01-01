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

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from google.auth import crypt, jwt
from google.auth import exceptions as google_auth_exceptions

from artalized_server.auth import (
    ARTALIZED_GOOGLE_CLIENT_ID,
    AllowedAccountsFilter,
    GoogleTokenVerifier,
    Session,
    SessionStore,
    TokenVerificationError,
    TokenVerificationUnreachableError,
    VerifiedIdentity,
)


def test_allowed_accounts_filter_permits_listed_email():
    f = AllowedAccountsFilter(frozenset({"alice@example.com", "bob@example.com"}))
    assert f.is_allowed("alice@example.com") is True
    assert f.is_allowed("bob@example.com") is True


def test_allowed_accounts_filter_rejects_unlisted_email():
    f = AllowedAccountsFilter(frozenset({"alice@example.com"}))
    assert f.is_allowed("eve@example.com") is False


def test_allowed_accounts_filter_rejects_none_email():
    f = AllowedAccountsFilter(frozenset({"alice@example.com"}))
    assert f.is_allowed(None) is False


def test_allowed_accounts_filter_len():
    f = AllowedAccountsFilter(frozenset({"a@x.com", "b@x.com", "c@x.com"}))
    assert len(f) == 3


def test_session_store_creates_unique_tokens(tmp_path):
    store = SessionStore(tmp_path / "state.db")
    store.open()
    a = store.create(VerifiedIdentity(user_sub="user-1", email="a@example.com"))
    b = store.create(VerifiedIdentity(user_sub="user-1", email="a@example.com"))
    assert isinstance(a, Session)
    assert isinstance(b, Session)
    assert a.token != b.token
    assert a.user_sub == b.user_sub == "user-1"
    store.close()


def test_session_store_get_returns_known_session(tmp_path):
    store = SessionStore(tmp_path / "state.db")
    store.open()
    session = store.create(VerifiedIdentity(user_sub="user-2", email=None))
    fetched = store.get(session.token)
    assert fetched == session
    store.close()


def test_session_store_get_returns_none_for_unknown_token(tmp_path):
    store = SessionStore(tmp_path / "state.db")
    store.open()
    assert store.get("not-a-real-token") is None
    store.close()


def test_session_store_revoke_removes_session(tmp_path):
    store = SessionStore(tmp_path / "state.db")
    store.open()
    session = store.create(VerifiedIdentity(user_sub="user-3", email=None))
    assert store.revoke(session.token) is True
    assert store.get(session.token) is None
    assert store.revoke(session.token) is False
    store.close()


def test_session_store_treats_a_token_that_cannot_be_encoded_as_unknown(tmp_path):
    store = SessionStore(tmp_path / "state.db")
    store.open()
    try:
        found = (store.get("\ud800"), store.revoke("\ud800"))
    except UnicodeEncodeError as error:
        pytest.fail(f"the token reached the database: {error}")
    finally:
        store.close()
    assert found == (None, False)


def test_session_store_persists_across_reopen(tmp_path):
    db_path = tmp_path / "state.db"
    store = SessionStore(db_path)
    store.open()
    session = store.create(VerifiedIdentity(user_sub="user-4", email="u@x.com"))
    store.close()

    store2 = SessionStore(db_path)
    store2.open()
    fetched = store2.get(session.token)
    assert fetched is not None
    assert fetched.user_sub == "user-4"
    assert fetched.email == "u@x.com"
    store2.close()


def _set_age(db_path: Path, token: str, seconds: float) -> str:
    created_at = (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE sessions SET created_at = ? WHERE token = ?", (created_at, token))
    conn.close()
    return created_at


def _created_at(db_path: Path, token: str) -> str:
    with sqlite3.connect(db_path) as conn:
        row = conn.execute("SELECT created_at FROM sessions WHERE token = ?", (token,)).fetchone()
    conn.close()
    return row[0]


def test_session_store_get_refuses_and_removes_an_expired_session(tmp_path):
    store = SessionStore(tmp_path / "state.db", ttl_seconds=3600)
    store.open()
    session = store.create(VerifiedIdentity(user_sub="user-5", email=None))
    _set_age(tmp_path / "state.db", session.token, 3601)
    assert store.get(session.token) is None
    assert len(store) == 0
    store.close()


def test_a_valid_session_survives_a_reopen_and_keeps_its_sign_in_time(tmp_path):
    db_path = tmp_path / "state.db"
    store = SessionStore(db_path, ttl_seconds=3600)
    store.open()
    session = store.create(VerifiedIdentity(user_sub="user-6", email=None))
    signed_in = _set_age(db_path, session.token, 3000)
    assert store.get(session.token) == session
    store.close()

    reopened = SessionStore(db_path, ttl_seconds=3600)
    reopened.open()
    assert reopened.prune_expired() == 0
    assert reopened.get(session.token) == session
    assert _created_at(db_path, session.token) == signed_in
    _set_age(db_path, session.token, 3601)
    assert reopened.get(session.token) is None
    reopened.close()


def test_session_store_prune_expired(tmp_path):
    store = SessionStore(tmp_path / "state.db", ttl_seconds=0)
    store.open()
    store.create(VerifiedIdentity(user_sub="old-user", email=None))
    pruned = store.prune_expired()
    assert pruned == 1
    assert len(store) == 0
    store.close()


def test_session_store_prune_keeps_fresh_sessions(tmp_path):
    store = SessionStore(tmp_path / "state.db", ttl_seconds=86400)
    store.open()
    store.create(VerifiedIdentity(user_sub="fresh-user", email=None))
    pruned = store.prune_expired()
    assert pruned == 0
    assert len(store) == 1
    store.close()


def test_session_store_concurrent_reads_each_get_their_own_session(tmp_path):
    """Threads share one connection; none may be answered with another user's session."""
    store = SessionStore(tmp_path / "sessions.db")
    store.open()
    sessions = [
        store.create(VerifiedIdentity(user_sub=f"user-{number}", email=None)) for number in range(8)
    ]

    def read_repeatedly(session) -> set[str]:
        return {store.get(session.token).user_sub for _ in range(1000)}

    try:
        with ThreadPoolExecutor(len(sessions)) as threads:
            found = list(threads.map(read_repeatedly, sessions))
    finally:
        store.close()

    assert found == [{session.user_sub} for session in sessions]


def test_google_token_verifier_wraps_value_error_as_verification_error(monkeypatch):
    verifier = GoogleTokenVerifier()

    def _raise(*_args, **_kwargs):
        raise ValueError("token expired")

    monkeypatch.setattr("artalized_server.auth.google_id_token.verify_oauth2_token", _raise)
    with pytest.raises(TokenVerificationError) as exc_info:
        verifier.verify("bad-token")
    assert "token expired" in str(exc_info.value)


def test_google_token_verifier_returns_identity_on_success(monkeypatch):
    verifier = GoogleTokenVerifier()
    monkeypatch.setattr(
        "artalized_server.auth.google_id_token.verify_oauth2_token",
        lambda *a, **kw: {
            "sub": "user-99",
            "email": "u@example.com",
            "email_verified": True,
        },
    )
    identity = verifier.verify("good-token")
    assert identity == VerifiedIdentity(user_sub="user-99", email="u@example.com")


def test_google_token_verifier_rejects_payload_without_sub(monkeypatch):
    verifier = GoogleTokenVerifier()
    monkeypatch.setattr(
        "artalized_server.auth.google_id_token.verify_oauth2_token",
        lambda *a, **kw: {"email": "u@example.com"},
    )
    with pytest.raises(TokenVerificationError):
        verifier.verify("missing-sub-token")


def test_google_token_verifier_normalizes_missing_email(monkeypatch):
    verifier = GoogleTokenVerifier()
    monkeypatch.setattr(
        "artalized_server.auth.google_id_token.verify_oauth2_token",
        lambda *a, **kw: {"sub": "user-100"},
    )
    identity = verifier.verify("ok-token")
    assert identity.email is None


@pytest.fixture
def google_sign_in(monkeypatch):
    """Sign tokens as Google would, with a key of this test in place of Google's."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    )
    public_pem = key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    monkeypatch.setattr(
        "artalized_server.auth.google_id_token._fetch_certs", lambda *_: {"key": public_pem}
    )
    signer = crypt.RSASigner.from_string(private_pem, key_id="key")

    def sign(client_id: str, **claims: object) -> str:
        now = int(datetime.now(timezone.utc).timestamp())
        payload = {
            "iss": "https://accounts.google.com",
            "aud": client_id,
            "sub": "user-1",
            "email": "u@example.com",
            "email_verified": True,
            "iat": now,
            "exp": now + 3600,
            **claims,
        }
        return jwt.encode(signer, payload).decode()

    return sign


def test_a_sign_in_made_for_the_artalized_client_is_accepted(google_sign_in):
    identity = GoogleTokenVerifier().verify(google_sign_in(ARTALIZED_GOOGLE_CLIENT_ID))
    assert identity == VerifiedIdentity(user_sub="user-1", email="u@example.com")


def test_a_sign_in_made_for_another_app_is_refused(google_sign_in):
    with pytest.raises(TokenVerificationError, match="audience"):
        GoogleTokenVerifier().verify(google_sign_in("other-app.apps.googleusercontent.com"))


def test_a_listed_app_is_accepted_beside_the_artalized_client(google_sign_in):
    verifier = GoogleTokenVerifier((ARTALIZED_GOOGLE_CLIENT_ID, "add-on"))
    for client_id in (ARTALIZED_GOOGLE_CLIENT_ID, "add-on"):
        assert verifier.verify(google_sign_in(client_id)).user_sub == "user-1"


@pytest.mark.parametrize("client_ids", [(), ("",), ("add-on", " ")])
def test_the_audience_check_cannot_be_switched_off(client_ids):
    with pytest.raises(ValueError, match="client ID"):
        GoogleTokenVerifier(client_ids)


@pytest.mark.parametrize("verified", [False, None, "true"])
def test_an_address_google_has_not_verified_is_not_used(google_sign_in, verified):
    token = google_sign_in(ARTALIZED_GOOGLE_CLIENT_ID, email_verified=verified)
    assert GoogleTokenVerifier().verify(token) == VerifiedIdentity(user_sub="user-1", email=None)


# REQ-SERVER-026 AC-003: a transport error (offline, DNS failure) reaching Google's
# certs endpoint is a distinct failure mode from a bad/expired token, and must not
# be swallowed by the generic ValueError handler above.


def test_google_token_verifier_wraps_transport_error_as_unreachable(monkeypatch):
    verifier = GoogleTokenVerifier()

    def _raise(*_args, **_kwargs):
        raise google_auth_exceptions.TransportError("Name or service not known")

    monkeypatch.setattr("artalized_server.auth.google_id_token.verify_oauth2_token", _raise)
    with pytest.raises(TokenVerificationUnreachableError) as exc_info:
        verifier.verify("some-token")
    assert "Name or service not known" in str(exc_info.value)


def test_token_verification_unreachable_error_is_a_verification_error():
    """A subtype of `TokenVerificationError` so any existing broad `except` still catches it."""
    assert issubclass(TokenVerificationUnreachableError, TokenVerificationError)
