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

"""Publisher signing: detached Ed25519 signatures over a pack declaration or an
add-on manifest, verified offline against an operator-managed trust file.

This module is mirrored verbatim into ``server/artalized_server/publisher_signing.py``
(see the byte-identity test in ``server/tests/test_publisher_signing_mirror.py``), the
same pattern ``pack_capabilities.py`` already uses. It therefore imports only the
standard library and ``cryptography`` -- never another ``artalized_pipeline`` module --
so both packages can carry an identical copy without importing each other.
"""

from __future__ import annotations

import base64
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

SIGNATURE_FORMAT = "artalized-publisher-signature/v1"

TRUST_FILENAME = "trusted-publishers.json"

_PUBLISHER_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")

_PUBLIC_KEY_PREFIX = "ed25519:"

_ED25519_SIGNATURE_LENGTH = 64
_ED25519_PUBLIC_KEY_LENGTH = 32


class PublisherSignatureFormatError(ValueError):
    """A declared publisher/signature pair is malformed."""


class TrustPolicyError(ValueError):
    """The workspace's trust file is missing required structure or is malformed."""


class PublisherVerificationError(Exception):
    """Verification refused a signed (or unsigned) subject.

    Carries the stable ``reason_code`` and a human-readable ``message`` following the
    format: "<Kind> '<name>' from publisher '<publisher or unknown>' was refused:
    <reason sentence>. Nothing was <fetched or unpacked | stored>."
    """

    def __init__(
        self,
        subject_kind: str,
        subject_name: str,
        publisher: str | None,
        reason_code: str,
        message: str,
    ) -> None:
        super().__init__(message)
        self.subject_kind = subject_kind
        self.subject_name = subject_name
        self.publisher = publisher
        self.reason_code = reason_code
        self.message = message


@dataclass(frozen=True)
class PublisherSignature:
    """A declared publisher id and base64-encoded Ed25519 signature."""

    publisher: str
    signature: str


@dataclass(frozen=True)
class TrustedPublisher:
    """One operator-trusted publisher: a display name and Ed25519 public key."""

    publisher_id: str
    name: str
    public_key: bytes


@dataclass(frozen=True)
class TrustPolicy:
    """The workspace's signature policy: whether to require one, and who is trusted."""

    require_signatures: bool
    publishers: dict[str, TrustedPublisher]


@dataclass(frozen=True)
class VerificationOutcome:
    """The result of a successful (non-refusing) verification."""

    status: Literal["verified", "unsigned"]
    publisher_id: str | None
    publisher_name: str | None


def parse_declared_signature(entry: dict) -> PublisherSignature | None:
    """Parse a declaration's ``publisher``/``signature`` pair.

    Both fields must be present together or both absent; ``None`` means unsigned.
    Raises ``PublisherSignatureFormatError`` for any other malformed combination.
    """
    publisher = entry.get("publisher")
    signature = entry.get("signature")

    if publisher is None and signature is None:
        return None

    if publisher is None or signature is None:
        raise PublisherSignatureFormatError(
            "'publisher' and 'signature' must both be present or both absent"
        )

    if not isinstance(publisher, str) or not publisher:
        raise PublisherSignatureFormatError("'publisher' must be a non-empty string")

    if not isinstance(signature, str) or not signature:
        raise PublisherSignatureFormatError("'signature' must be a non-empty string")

    if not _PUBLISHER_ID_PATTERN.match(publisher):
        raise PublisherSignatureFormatError(
            f"'publisher' {publisher!r} does not match the required id pattern"
        )

    _decode_signature_bytes(signature)

    return PublisherSignature(publisher=publisher, signature=signature)


def _decode_signature_bytes(signature: str) -> bytes:
    try:
        raw = base64.b64decode(signature, validate=True)
    except Exception as exc:
        raise PublisherSignatureFormatError("'signature' is not valid base64") from exc

    if len(raw) != _ED25519_SIGNATURE_LENGTH:
        raise PublisherSignatureFormatError(
            f"'signature' must decode to exactly {_ED25519_SIGNATURE_LENGTH} bytes"
        )

    return raw


def pack_statement(publisher: str, name: str, origin_location: str, origin_identity: str) -> bytes:
    """Build the domain-separated statement signed over a pack declaration."""
    lines = [
        SIGNATURE_FORMAT,
        "kind=pack",
        f"publisher={publisher}",
        f"name={name}",
        f"origin={origin_location}",
        f"identity={origin_identity}",
    ]
    return "\n".join(lines).encode("utf-8")


def addon_statement(publisher: str, addon: str, manifest: dict) -> bytes:
    """Build the domain-separated statement signed over an add-on manifest.

    The canonical manifest digest excludes ``publisher_signature`` itself (the
    signature cannot cover its own carrier) and is stable under key reordering.
    """
    manifest_without_signature = {
        key: value for key, value in manifest.items() if key != "publisher_signature"
    }
    canonical = json.dumps(
        manifest_without_signature,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    digest = _sha256_hex(canonical.encode("utf-8"))
    lines = [
        SIGNATURE_FORMAT,
        "kind=addon",
        f"publisher={publisher}",
        f"name={addon}",
        f"identity=sha256:{digest}",
    ]
    return "\n".join(lines).encode("utf-8")


def _sha256_hex(data: bytes) -> str:
    import hashlib

    return hashlib.sha256(data).hexdigest()


def load_trust_policy(artalized_dir: Path) -> TrustPolicy:
    """Load the workspace's trust file, or the accept-unsigned default if absent.

    Any malformed or unrecognized structure fails closed with ``TrustPolicyError``
    naming the file -- it never silently degrades to an accepting policy.
    """
    trust_file = artalized_dir / TRUST_FILENAME

    if not trust_file.exists():
        return TrustPolicy(require_signatures=False, publishers={})

    try:
        raw_text = trust_file.read_text(encoding="utf-8")
    except OSError as exc:
        raise TrustPolicyError(f"could not read {trust_file}: {exc}") from exc

    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise TrustPolicyError(f"{trust_file} is not valid JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise TrustPolicyError(f"{trust_file} must contain a JSON object")

    if data.get("version") != 1:
        raise TrustPolicyError(f"{trust_file} has an unrecognized 'version'")

    require_signatures = data.get("require_signatures", False)
    if not isinstance(require_signatures, bool):
        raise TrustPolicyError(f"{trust_file} 'require_signatures' must be a boolean")

    publishers_raw = data.get("publishers", {})
    if not isinstance(publishers_raw, dict):
        raise TrustPolicyError(f"{trust_file} 'publishers' must be an object")

    publishers: dict[str, TrustedPublisher] = {}
    for publisher_id, entry in publishers_raw.items():
        if not isinstance(entry, dict):
            raise TrustPolicyError(
                f"{trust_file} publisher {publisher_id!r} entry must be an object"
            )

        name = entry.get("name")
        if not isinstance(name, str) or not name:
            raise TrustPolicyError(f"{trust_file} publisher {publisher_id!r} is missing a 'name'")

        public_key_str = entry.get("public_key")
        public_key = _parse_public_key(public_key_str, trust_file, publisher_id)

        publishers[publisher_id] = TrustedPublisher(
            publisher_id=publisher_id, name=name, public_key=public_key
        )

    return TrustPolicy(require_signatures=require_signatures, publishers=publishers)


def _parse_public_key(public_key_str: object, trust_file: Path, publisher_id: str) -> bytes:
    if not isinstance(public_key_str, str) or not public_key_str.startswith(_PUBLIC_KEY_PREFIX):
        raise TrustPolicyError(
            f"{trust_file} publisher {publisher_id!r} 'public_key' must start with "
            f"{_PUBLIC_KEY_PREFIX!r}"
        )

    encoded = public_key_str[len(_PUBLIC_KEY_PREFIX) :]
    try:
        raw = base64.b64decode(encoded, validate=True)
    except Exception as exc:
        raise TrustPolicyError(
            f"{trust_file} publisher {publisher_id!r} 'public_key' is not valid base64"
        ) from exc

    if len(raw) != _ED25519_PUBLIC_KEY_LENGTH:
        raise TrustPolicyError(
            f"{trust_file} publisher {publisher_id!r} 'public_key' must decode to "
            f"exactly {_ED25519_PUBLIC_KEY_LENGTH} bytes"
        )

    return raw


def verify(
    subject_kind: Literal["pack", "addon"],
    subject_name: str,
    signature: PublisherSignature | None,
    statement_builder,
    policy: TrustPolicy,
) -> VerificationOutcome:
    """Verify a declared signature (or its absence) against the trust policy.

    ``statement_builder`` is a zero-argument callable returning the exact bytes that
    should have been signed, so callers build it lazily and only when a signature is
    actually present.
    """
    subject_label = _subject_label(subject_kind)
    nothing_clause = _nothing_clause(subject_kind)

    if signature is None:
        if policy.require_signatures:
            message = (
                f"{subject_label} '{subject_name}' from publisher 'unknown' was "
                f"refused: this workspace requires publisher signatures. "
                f"{nothing_clause}"
            )
            raise PublisherVerificationError(
                subject_kind, subject_name, None, "signature_missing", message
            )
        return VerificationOutcome(status="unsigned", publisher_id=None, publisher_name=None)

    trusted = policy.publishers.get(signature.publisher)
    if trusted is None:
        message = (
            f"{subject_label} '{subject_name}' from publisher "
            f"'{signature.publisher}' was refused: publisher is not trusted by this "
            f"workspace. {nothing_clause}"
        )
        raise PublisherVerificationError(
            subject_kind,
            subject_name,
            signature.publisher,
            "publisher_not_trusted",
            message,
        )

    statement = statement_builder()
    signature_bytes = _decode_signature_bytes(signature.signature)

    try:
        public_key = Ed25519PublicKey.from_public_bytes(trusted.public_key)
        public_key.verify(signature_bytes, statement)
    except InvalidSignature as exc:
        message = (
            f"{subject_label} '{subject_name}' from publisher "
            f"'{signature.publisher}' was refused: signature does not verify against "
            f"the trusted public key. {nothing_clause}"
        )
        raise PublisherVerificationError(
            subject_kind,
            subject_name,
            signature.publisher,
            "signature_invalid",
            message,
        ) from exc

    return VerificationOutcome(
        status="verified",
        publisher_id=trusted.publisher_id,
        publisher_name=trusted.name,
    )


def _subject_label(subject_kind: str) -> str:
    return "Pack" if subject_kind == "pack" else "Add-on"


def _nothing_clause(subject_kind: str) -> str:
    return "Nothing was fetched or unpacked." if subject_kind == "pack" else "Nothing was stored."


def generate_keypair() -> tuple[str, str]:
    """Generate a new Ed25519 keypair for publisher tooling.

    Returns ``(private_key_b64, public_key_str)`` where ``public_key_str`` carries the
    ``ed25519:`` prefix used throughout the trust file and declarations.
    """
    private_key = Ed25519PrivateKey.generate()
    private_bytes = private_key.private_bytes_raw()
    public_bytes = private_key.public_key().public_bytes_raw()

    private_key_b64 = base64.b64encode(private_bytes).decode("ascii")
    public_key_str = _PUBLIC_KEY_PREFIX + base64.b64encode(public_bytes).decode("ascii")

    return private_key_b64, public_key_str


def sign_statement(private_key_b64: str, statement: bytes) -> str:
    """Sign ``statement`` with a base64-encoded raw Ed25519 private key."""
    private_bytes = base64.b64decode(private_key_b64, validate=True)
    private_key = Ed25519PrivateKey.from_private_bytes(private_bytes)
    signature_bytes = private_key.sign(statement)
    return base64.b64encode(signature_bytes).decode("ascii")
