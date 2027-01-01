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

"""The signed manifest of published platform versions and the public API major each one serves.

A package index can say that a newer `artalized` exists, but not which public API major it
serves. The owner publishes that in `latest.json`, with a detached Ed25519 signature over its
exact bytes in `latest.json.sig`. Nothing in the manifest is read before the signature verifies
against the public key built in here, so a compromised download host cannot change the answer.
"""

import base64
import json
import time
from dataclasses import dataclass

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from packaging.version import Version

from artalized_pipeline.platform_version import PLATFORM_DISTRIBUTION
from artalized_pipeline.update_http import UpdateFetchError, fetch

__all__ = [
    "PLATFORM_MANIFEST_PUBLIC_KEY",
    "PLATFORM_MANIFEST_URL",
    "ManifestError",
    "PlatformManifest",
    "PlatformRelease",
    "fetch_platform_manifest",
    "parse_platform_manifest",
    "verify_manifest_signature",
]

PLATFORM_MANIFEST_URL = "https://artalized.com/downloads/platform/latest.json"

#: The publisher's Ed25519 public key (base64), the one the client builds in as well.
PLATFORM_MANIFEST_PUBLIC_KEY = "3vWMoiJD/Myt62mpFIuiBxyAkkWevVcnigIIzdTEMuQ="

_SCHEMA = 1
_MAX_MANIFEST_BYTES = 1024 * 1024
_MAX_SIGNATURE_BYTES = 1024
_DEFAULT_TIMEOUT_SECONDS = 5.0


class ManifestError(Exception):
    """The platform manifest is unreachable, not signed by the publisher, or malformed."""


@dataclass(frozen=True)
class PlatformRelease:
    """One published platform version and the public API it serves."""

    version: Version
    public_api_version: str
    public_api_major: int


@dataclass(frozen=True)
class PlatformManifest:
    """Every published platform version, as the publisher signed it."""

    latest: str
    releases: tuple[PlatformRelease, ...]

    def public_api_major(self, version: str) -> int | None:
        """The public API major `version` serves, or None when the manifest does not list it."""
        wanted = Version(version)
        majors = (item.public_api_major for item in self.releases if item.version == wanted)
        return next(majors, None)


def fetch_platform_manifest(
    url: str = PLATFORM_MANIFEST_URL,
    public_key: str = PLATFORM_MANIFEST_PUBLIC_KEY,
    timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
) -> PlatformManifest:
    """Fetch the manifest and its signature, verify it and parse it, else raise ManifestError."""
    deadline = time.monotonic() + timeout_seconds
    try:
        manifest = fetch(url, timeout_seconds=timeout_seconds, max_bytes=_MAX_MANIFEST_BYTES)
        signature = fetch(
            f"{url}.sig",
            timeout_seconds=max(deadline - time.monotonic(), 0.1),
            max_bytes=_MAX_SIGNATURE_BYTES,
        )
    except UpdateFetchError as error:
        raise ManifestError(f"the platform manifest is not available: {error}") from None
    verify_manifest_signature(manifest.body, signature.body, public_key)
    return parse_platform_manifest(manifest.body)


def verify_manifest_signature(
    body: bytes, signature: bytes, public_key: str = PLATFORM_MANIFEST_PUBLIC_KEY
) -> None:
    """Raise ManifestError unless `signature` (base64) signs the exact bytes of `body`."""
    key = Ed25519PublicKey.from_public_bytes(base64.b64decode(public_key, validate=True))
    try:
        key.verify(base64.b64decode(signature.strip(), validate=True), body)
    except (InvalidSignature, ValueError):
        raise ManifestError("the platform manifest has no valid publisher signature") from None


def parse_platform_manifest(body: bytes) -> PlatformManifest:
    """Read a manifest whose signature was verified; fields this version does not know are ignored."""
    try:
        document = json.loads(body)
        if document["schema"] != _SCHEMA or document["package"] != PLATFORM_DISTRIBUTION:
            raise ManifestError(
                "the platform manifest has a schema or package this server cannot read"
            )
        releases = tuple(_parse_release(entry) for entry in document["versions"])
        latest = str(Version(document["latest"]))
    except (ValueError, KeyError, TypeError, RecursionError):
        raise ManifestError("the platform manifest is malformed") from None
    return PlatformManifest(latest, releases)


def _parse_release(entry: dict) -> PlatformRelease:
    api_version, api_major = entry["public_api_version"], entry["public_api_major"]
    # The major decides whether an upgrade is offered, so it must agree with the full version.
    if type(api_major) is not int or not str(api_version).startswith(f"{api_major}."):
        raise ValueError("public_api_major does not match public_api_version")
    return PlatformRelease(Version(entry["version"]), api_version, api_major)
