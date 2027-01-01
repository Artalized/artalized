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

"""Tests for the publisher signing core module."""

from __future__ import annotations

import base64
import json

import pytest

from artalized_pipeline import publisher_signing as sig


def _trust_file(tmp_path, publisher_id, public_key_str, require_signatures=False):
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / sig.TRUST_FILENAME).write_text(
        json.dumps(
            {
                "version": 1,
                "require_signatures": require_signatures,
                "publishers": {
                    publisher_id: {
                        "name": "Example Publisher",
                        "public_key": public_key_str,
                    }
                },
            }
        )
    )
    return artalized_dir


def test_round_trip_sign_and_verify(tmp_path):
    private_key_b64, public_key_str = sig.generate_keypair()
    artalized_dir = _trust_file(tmp_path, "acme", public_key_str)
    policy = sig.load_trust_policy(artalized_dir)

    statement = sig.pack_statement("acme", "my-pack", "https://example.com/pack", "sha256:abc")
    signature_b64 = sig.sign_statement(private_key_b64, statement)
    declared = sig.parse_declared_signature({"publisher": "acme", "signature": signature_b64})

    outcome = sig.verify("pack", "my-pack", declared, lambda: statement, policy)

    assert outcome.status == "verified"
    assert outcome.publisher_id == "acme"
    assert outcome.publisher_name == "Example Publisher"


def test_signature_missing_when_required(tmp_path):
    _, public_key_str = sig.generate_keypair()
    artalized_dir = _trust_file(tmp_path, "acme", public_key_str, require_signatures=True)
    policy = sig.load_trust_policy(artalized_dir)

    with pytest.raises(sig.PublisherVerificationError) as exc_info:
        sig.verify("pack", "my-pack", None, lambda: b"unused", policy)

    assert exc_info.value.reason_code == "signature_missing"
    assert "Nothing was fetched or unpacked." in exc_info.value.message


def test_unsigned_accepted_when_not_required(tmp_path):
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()
    policy = sig.load_trust_policy(artalized_dir)

    outcome = sig.verify("pack", "my-pack", None, lambda: b"unused", policy)

    assert outcome.status == "unsigned"
    assert outcome.publisher_id is None
    assert outcome.publisher_name is None


def test_publisher_not_trusted(tmp_path):
    private_key_b64, _ = sig.generate_keypair()
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()
    policy = sig.load_trust_policy(artalized_dir)  # no publishers trusted

    statement = sig.pack_statement("acme", "my-pack", "https://example.com/pack", "sha256:abc")
    signature_b64 = sig.sign_statement(private_key_b64, statement)
    declared = sig.parse_declared_signature({"publisher": "acme", "signature": signature_b64})

    with pytest.raises(sig.PublisherVerificationError) as exc_info:
        sig.verify("pack", "my-pack", declared, lambda: statement, policy)

    assert exc_info.value.reason_code == "publisher_not_trusted"
    assert "publisher 'acme'" in exc_info.value.message


def test_signature_invalid_on_tampered_name(tmp_path):
    private_key_b64, public_key_str = sig.generate_keypair()
    artalized_dir = _trust_file(tmp_path, "acme", public_key_str)
    policy = sig.load_trust_policy(artalized_dir)

    signed_statement = sig.pack_statement(
        "acme", "my-pack", "https://example.com/pack", "sha256:abc"
    )
    signature_b64 = sig.sign_statement(private_key_b64, signed_statement)
    declared = sig.parse_declared_signature({"publisher": "acme", "signature": signature_b64})

    tampered_statement = sig.pack_statement(
        "acme", "other-pack", "https://example.com/pack", "sha256:abc"
    )

    with pytest.raises(sig.PublisherVerificationError) as exc_info:
        sig.verify("pack", "other-pack", declared, lambda: tampered_statement, policy)

    assert exc_info.value.reason_code == "signature_invalid"


def test_signature_invalid_on_tampered_origin(tmp_path):
    private_key_b64, public_key_str = sig.generate_keypair()
    artalized_dir = _trust_file(tmp_path, "acme", public_key_str)
    policy = sig.load_trust_policy(artalized_dir)

    signed_statement = sig.pack_statement(
        "acme", "my-pack", "https://example.com/pack", "sha256:abc"
    )
    signature_b64 = sig.sign_statement(private_key_b64, signed_statement)
    declared = sig.parse_declared_signature({"publisher": "acme", "signature": signature_b64})

    tampered_statement = sig.pack_statement(
        "acme", "my-pack", "https://example.com/different", "sha256:abc"
    )

    with pytest.raises(sig.PublisherVerificationError) as exc_info:
        sig.verify("pack", "my-pack", declared, lambda: tampered_statement, policy)

    assert exc_info.value.reason_code == "signature_invalid"


def test_signature_invalid_on_tampered_identity(tmp_path):
    private_key_b64, public_key_str = sig.generate_keypair()
    artalized_dir = _trust_file(tmp_path, "acme", public_key_str)
    policy = sig.load_trust_policy(artalized_dir)

    signed_statement = sig.pack_statement(
        "acme", "my-pack", "https://example.com/pack", "sha256:abc"
    )
    signature_b64 = sig.sign_statement(private_key_b64, signed_statement)
    declared = sig.parse_declared_signature({"publisher": "acme", "signature": signature_b64})

    tampered_statement = sig.pack_statement(
        "acme", "my-pack", "https://example.com/pack", "sha256:def"
    )

    with pytest.raises(sig.PublisherVerificationError) as exc_info:
        sig.verify("pack", "my-pack", declared, lambda: tampered_statement, policy)

    assert exc_info.value.reason_code == "signature_invalid"


def test_missing_trust_file_means_accept_unsigned(tmp_path):
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()

    policy = sig.load_trust_policy(artalized_dir)

    assert policy.require_signatures is False
    assert policy.publishers == {}


def test_malformed_trust_file_refused(tmp_path):
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()
    (artalized_dir / sig.TRUST_FILENAME).write_text("{not valid json")

    with pytest.raises(sig.TrustPolicyError):
        sig.load_trust_policy(artalized_dir)


def test_malformed_trust_file_unknown_version_refused(tmp_path):
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()
    (artalized_dir / sig.TRUST_FILENAME).write_text(json.dumps({"version": 2}))

    with pytest.raises(sig.TrustPolicyError):
        sig.load_trust_policy(artalized_dir)


def test_malformed_trust_file_bad_public_key_refused(tmp_path):
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir()
    (artalized_dir / sig.TRUST_FILENAME).write_text(
        json.dumps(
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme", "public_key": "not-prefixed"}},
            }
        )
    )

    with pytest.raises(sig.TrustPolicyError):
        sig.load_trust_policy(artalized_dir)


def test_parse_declared_signature_both_absent_is_none():
    assert sig.parse_declared_signature({}) is None


def test_parse_declared_signature_publisher_without_signature_raises():
    with pytest.raises(sig.PublisherSignatureFormatError):
        sig.parse_declared_signature({"publisher": "acme"})


def test_parse_declared_signature_signature_without_publisher_raises():
    valid_signature = base64.b64encode(b"0" * 64).decode("ascii")
    with pytest.raises(sig.PublisherSignatureFormatError):
        sig.parse_declared_signature({"signature": valid_signature})


def test_parse_declared_signature_bad_signature_length_raises():
    bad_signature = base64.b64encode(b"short").decode("ascii")
    with pytest.raises(sig.PublisherSignatureFormatError):
        sig.parse_declared_signature({"publisher": "acme", "signature": bad_signature})


def test_parse_declared_signature_bad_publisher_pattern_raises():
    valid_signature = base64.b64encode(b"0" * 64).decode("ascii")
    with pytest.raises(sig.PublisherSignatureFormatError):
        sig.parse_declared_signature({"publisher": "Not_Valid!", "signature": valid_signature})


def test_addon_statement_ignores_key_order_and_excludes_signature():
    manifest_a = {
        "addon": "my-addon",
        "version": "1.0",
        "publisher_signature": {"publisher": "acme", "signature": "xyz"},
    }
    manifest_b = {
        "publisher_signature": {"publisher": "different", "signature": "abc"},
        "version": "1.0",
        "addon": "my-addon",
    }

    statement_a = sig.addon_statement("acme", "my-addon", manifest_a)
    statement_b = sig.addon_statement("acme", "my-addon", manifest_b)

    assert statement_a == statement_b


def test_addon_statement_changes_when_manifest_content_changes():
    manifest_a = {"addon": "my-addon", "version": "1.0"}
    manifest_b = {"addon": "my-addon", "version": "2.0"}

    statement_a = sig.addon_statement("acme", "my-addon", manifest_a)
    statement_b = sig.addon_statement("acme", "my-addon", manifest_b)

    assert statement_a != statement_b
