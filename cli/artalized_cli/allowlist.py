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

"""Shared request builders and response types for the allowlist surface.

The one-shot subcommand handlers (``cli/artalized_cli/commands/allowlist.py``) construct
WebSocket payloads through the helpers in this module, so the wire format is owned by one
place and can be tested without a connection.
"""

from dataclasses import dataclass

# Sentinel used in error envelopes when the server omits a code. The CLI still
# needs to print *something* in the ``error[<code>]: <message>`` form so admins
# can diagnose the rejection without grepping the server log.
_DEFAULT_ERROR_CODE: str = "unknown"


# Response message types the CLI awaits, paired with the request that triggers
# them. The subcommand handlers pass these to ``ServerClient.request`` as
# the ``expected_types`` set; including ``"error"`` lets the same call resolve
# both the success and the structured-rejection responses (AC-004).
ADD_RESPONSE_TYPES: tuple[str, ...] = ("allowlist_added", "error")
REMOVE_RESPONSE_TYPES: tuple[str, ...] = ("allowlist_removed", "error")
LIST_RESPONSE_TYPES: tuple[str, ...] = ("allowlist", "error")
SET_ACCESS_RESPONSE_TYPES: tuple[str, ...] = ("allowlist_access_set", "error")

# Default access level applied to entries surfaced without an explicit value.
# Mirrors the server-side default so older responses render consistently.
_DEFAULT_ACCESS: str = "read-only"


@dataclass(frozen=True)
class AllowlistEntry:
    """One row in a project's visibility allowlist.

    The ``subject`` field carries the bound Google subject once the
    participant has authenticated; it is ``None`` for entries that have not
    yet been bound (per the Server Contract section of REQ-CLI-009). The
    ``access`` field is the write-permission level (``read-only`` |
    ``read-write``) layered on the visibility allowlist (REQ-SERVER-013).
    """

    email: str
    subject: str | None
    access: str
    added_at: str


def build_add_request(project_id: str, email: str) -> dict:
    return {
        "type": "allowlist_add",
        "project_id": project_id,
        "email": email,
    }


def build_remove_request(project_id: str, email: str) -> dict:
    return {
        "type": "allowlist_remove",
        "project_id": project_id,
        "email": email,
    }


def build_list_request(project_id: str) -> dict:
    return {
        "type": "list_allowlist",
        "project_id": project_id,
    }


def build_set_access_request(project_id: str, email: str, access: str) -> dict:
    return {
        "type": "allowlist_set_access",
        "project_id": project_id,
        "email": email,
        "access": access,
    }


def parse_list_response(payload: dict) -> list[AllowlistEntry]:
    """Convert a server ``allowlist`` payload into typed entries.

    The server returns a list of objects shaped ``{email, subject, added_at}``.
    Missing or absent ``subject`` is normalised to ``None`` so downstream
    rendering can treat unbound participants uniformly.
    """
    raw_entries = payload.get("entries", [])
    entries: list[AllowlistEntry] = []
    for raw in raw_entries:
        subject = raw.get("subject")
        if subject == "":
            subject = None
        entries.append(
            AllowlistEntry(
                email=raw["email"],
                subject=subject,
                access=raw.get("access") or _DEFAULT_ACCESS,
                added_at=raw["added_at"],
            )
        )
    return entries


def format_error_envelope(error_msg: dict) -> str:
    """Format a server ``error`` envelope as ``error[<code>]: <message>``.

    AC-004 fixes the wire format admins see on stderr; concentrating the
    formatter here keeps every subcommand handler aligned on the same string
    shape.
    """
    code = error_msg.get("code") or _DEFAULT_ERROR_CODE
    message = error_msg.get("message", "")
    return f"error[{code}]: {message}"
