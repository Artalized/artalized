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

"""The public add-on API version line and its pre-authentication discovery document.

The public add-on API -- the parity subset of the WebSocket surface any client
may build against -- carries its own semantic version, distinct from the
platform release version and from the platform range a pack declares
(``supported_artalized_version``). This module is the one machine-readable place
that version is held: every published reference to it (the discovery document,
``server.info``, the generated API reference) derives from ``PUBLIC_API_VERSION``
rather than restating it.

The compatibility boundary is the MAJOR component. Within one major, changes are
additive only -- new verbs, new optional fields, new server-pushed event types --
and a client ignores what it does not know. A change that removes or renames a
public verb, removes or retypes a field, or alters the handshake is breaking and
requires a new major. While the version carries a pre-release identifier the
contract is published but not yet frozen; the policy above is fixed now either
way.

Discovery is deliberately *not* part of the WebSocket envelope contract: a
version negotiation reachable only after the negotiation succeeded is not a
negotiation. The discovery document is served over plain HTTP GET on the same
port the WebSocket endpoint binds, so a connecting client can read the server's
advertised version and authentication mode before presenting any credential and
fail closed on a major mismatch without a speculative authentication round trip.
The document's shape is frozen across majors: fields are never removed or
renamed, only their values change.
"""

from enum import Enum

# The single machine-readable declaration of the public add-on API version.
# Semantic version; the MAJOR component is the compatibility boundary. The
# pre-release identifier marks the contract as published but not yet frozen.
PUBLIC_API_VERSION = "1.21.0-alpha"


def _parse_major(version: str) -> int:
    """Derive the major component from a semantic version string."""
    return int(version.split(".", 1)[0])


# The compatibility boundary a client pins on, derived -- never restated.
PUBLIC_API_MAJOR = _parse_major(PUBLIC_API_VERSION)


class ConnectionAuthMode(str, Enum):
    """How the server establishes a connecting caller's identity.

    Reported in the discovery document so a client knows which credential to
    present before it presents anything. Distinct from the AI-tool credential
    mode (``auth_mode.AuthMode``), which selects the credentials the server's
    own agent runtime uses and says nothing about connecting clients.

    - ``GOOGLE_OAUTH`` -- production: a Google ID token on ``auth``.
    - ``DEV_IDENTITIES`` -- a local development fixture maps bare tokens to
      identities; nothing observed is evidence about a production deployment.
    - ``NONE`` -- no-auth mode: sign-in is optional and every connection shares
      one anonymous session; no connection can be classified as an add-on.
    """

    GOOGLE_OAUTH = "google-oauth"
    DEV_IDENTITIES = "dev-identities"
    NONE = "none"


# How a registered add-on authenticates, regardless of the connection auth mode
# above: it presents the opaque token issued at registration. A constant rather
# than a mode -- there is exactly one add-on credential path.
ADDON_AUTH_SCHEME = "registration-token"


def render_version_block() -> str:
    """Render the published reference's version statement.

    Embedded between generator markers in the public API reference and
    regenerated from here, so no published document restates the version as a
    hand-maintained literal.
    """
    return (
        f"The current public add-on API version is **`{PUBLIC_API_VERSION}`** "
        f"(major `{PUBLIC_API_MAJOR}`)."
    )


def discovery_document(connection_auth: ConnectionAuthMode) -> dict:
    """Build the pre-authentication discovery document.

    The shape is frozen across majors: a future major may change the envelope
    contract or the handshake, but never this document, so an incompatible
    client can always learn why it is incompatible.
    """
    return {
        "service": "artalized",
        "public_api_version": PUBLIC_API_VERSION,
        "public_api_major": PUBLIC_API_MAJOR,
        "authentication": {
            "connection": connection_auth.value,
            "addon": ADDON_AUTH_SCHEME,
        },
    }
