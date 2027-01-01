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

"""Shared request builders, typed views, and formatters for the config/audit surface.

The one-shot subcommand handlers (``cli/artalized_cli/commands/config.py`` and
``cli/artalized_cli/commands/audit.py``) construct WebSocket payloads and render
responses through the helpers here, so the wire format and the table/text and
``--json`` renderings are each owned by one place (AC-006).
"""

import json
from dataclasses import dataclass

# Response message types the CLI awaits, paired with the request that triggers
# them. Including ``"error"`` lets a single ``ServerClient.request`` call resolve
# both the success and the structured-rejection responses.
CONFIG_RESPONSE_TYPES: tuple[str, ...] = ("config", "error")
AUDIT_LIST_RESPONSE_TYPES: tuple[str, ...] = ("audit_entries", "error")
AUDIT_SHOW_RESPONSE_TYPES: tuple[str, ...] = ("audit_event", "error")


@dataclass(frozen=True)
class AllowlistCount:
    """Per-project allowlist size reported by ``config show`` (OQ-002)."""

    project_id: str
    name: str
    count: int


@dataclass(frozen=True)
class ServerConfigView:
    """The read-only server configuration surfaced by ``config show``."""

    auth_mode: str
    bind_address: str
    registration_policy: str
    no_auth: bool
    allowlist_counts: list[AllowlistCount]


@dataclass(frozen=True)
class AuditEntry:
    """One audit-trail event surfaced by ``audit list`` / ``audit show``.

    ``node_id`` is populated only by events about a pipeline node; ``reason``
    carries the decision code of an authorization event and is ``None`` on
    servers that predate the field.
    """

    id: str
    event_type: str
    timestamp: str
    caller_identity: str | None
    client_kind: str
    source_endpoint: str | None
    code: str | None
    node_id: str | None
    requested_resource: str | None
    reason: str | None = None


@dataclass(frozen=True)
class AuditListPage:
    """A page of audit entries plus the server's truncation signal (arch-003).

    ``entries`` is the returned (capped) page; ``total`` is how many events
    matched the filter server-side, ``limit`` the applied cap, and ``truncated``
    is true when older matches were dropped. The signal lets the CLI warn that
    the view is incomplete instead of silently presenting a capped set as whole.
    """

    entries: list[AuditEntry]
    total: int
    limit: int
    truncated: bool


def build_config_show_request() -> dict:
    return {"type": "config_show"}


def build_audit_list_request(since: str | None = None, event_type: str | None = None) -> dict:
    """Build an ``audit_list`` request, omitting absent filters.

    Absent filters are left off the payload entirely (rather than sent as null)
    so the request matches the server's optional-field contract and the byte
    stream is minimal and stable.
    """
    request: dict = {"type": "audit_list"}
    if since is not None:
        request["since"] = since
    if event_type is not None:
        request["event_type"] = event_type
    return request


def build_audit_show_request(event_id: str) -> dict:
    return {"type": "audit_show", "event_id": event_id}


def parse_config_response(payload: dict) -> ServerConfigView:
    counts = [
        AllowlistCount(
            project_id=raw.get("project_id", ""),
            name=raw.get("name", ""),
            count=int(raw.get("count", 0)),
        )
        for raw in payload.get("allowlist_counts", [])
    ]
    return ServerConfigView(
        auth_mode=payload.get("auth_mode", ""),
        bind_address=payload.get("bind_address", ""),
        registration_policy=payload.get("registration_policy", ""),
        no_auth=bool(payload.get("no_auth", False)),
        allowlist_counts=counts,
    )


def _parse_audit_entry(raw: dict) -> AuditEntry:
    return AuditEntry(
        id=raw.get("id", ""),
        event_type=raw.get("event_type", ""),
        timestamp=raw.get("timestamp", ""),
        caller_identity=raw.get("caller_identity"),
        client_kind=raw.get("client_kind", ""),
        source_endpoint=raw.get("source_endpoint"),
        code=raw.get("code"),
        node_id=raw.get("node_id"),
        requested_resource=raw.get("requested_resource"),
        reason=raw.get("reason"),
    )


def parse_audit_entries(payload: dict) -> list[AuditEntry]:
    return [_parse_audit_entry(raw) for raw in payload.get("entries", [])]


def parse_audit_page(payload: dict) -> AuditListPage:
    """Parse an ``audit_entries`` payload including its truncation signal.

    Older servers that predate the ``total`` / ``limit`` / ``truncated`` fields
    are treated as a complete, non-truncated set (``total`` defaults to the
    number of entries), so the CLI never invents a false truncation warning.
    """
    entries = parse_audit_entries(payload)
    total = int(payload.get("total", len(entries)))
    limit = int(payload.get("limit", len(entries)))
    truncated = bool(payload.get("truncated", False))
    return AuditListPage(entries=entries, total=total, limit=limit, truncated=truncated)


def parse_audit_event(payload: dict) -> AuditEntry:
    return _parse_audit_entry(payload.get("event", {}))


# ---------------------------------------------------------------------------
# Formatters — shared by the config and audit subcommands.
# ---------------------------------------------------------------------------


def format_config_text(view: ServerConfigView) -> str:
    lines = [
        f"auth mode:            {view.auth_mode}",
        f"bind address:         {view.bind_address}",
        f"registration policy:  {view.registration_policy}",
        f"no-auth mode:         {'on' if view.no_auth else 'off'}",
        "allowlist counts:",
    ]
    if not view.allowlist_counts:
        lines.append("  (no projects)")
    else:
        for entry in view.allowlist_counts:
            lines.append(f"  {entry.name} ({entry.project_id}): {entry.count}")
    return "\n".join(lines)


def format_config_json(view: ServerConfigView) -> str:
    return json.dumps(
        {
            "auth_mode": view.auth_mode,
            "bind_address": view.bind_address,
            "registration_policy": view.registration_policy,
            "no_auth": view.no_auth,
            "allowlist_counts": [
                {
                    "project_id": entry.project_id,
                    "name": entry.name,
                    "count": entry.count,
                }
                for entry in view.allowlist_counts
            ],
        }
    )


def _audit_entry_dict(entry: AuditEntry) -> dict:
    return {
        "id": entry.id,
        "event_type": entry.event_type,
        "timestamp": entry.timestamp,
        "caller_identity": entry.caller_identity,
        "client_kind": entry.client_kind,
        "source_endpoint": entry.source_endpoint,
        "code": entry.code,
        "node_id": entry.node_id,
        "requested_resource": entry.requested_resource,
        "reason": entry.reason,
    }


def format_audit_table(entries: list[AuditEntry]) -> str:
    if not entries:
        return "no audit events"
    headers = ("id", "timestamp", "event_type", "client_kind")
    rows = [(entry.id, entry.timestamp, entry.event_type, entry.client_kind) for entry in entries]
    widths = [
        max(len(headers[col]), *(len(row[col]) for row in rows)) for col in range(len(headers))
    ]

    def _format_row(values: tuple[str, ...]) -> str:
        return "  ".join(value.ljust(widths[col]) for col, value in enumerate(values))

    separator = "  ".join("-" * width for width in widths)
    body = [_format_row(headers), separator]
    body.extend(_format_row(row) for row in rows)
    return "\n".join(body)


def format_audit_list_json(page: AuditListPage) -> str:
    """Render an audit-list page as a machine-readable JSON object.

    The object carries the truncation signal (``total`` / ``limit`` /
    ``truncated``) alongside ``entries`` so a script consuming stdout can detect
    that the server's cap dropped older matches (AC-007). The prose stderr note
    is not machine-parseable, so ``--json`` mode conveys the signal here on
    stdout -- mirroring the ``audit_entries`` wire payload -- while text mode
    keeps the stderr note. Emitting an object (not a bare array) matches
    ``config show --json`` and avoids the "later migration" AC-007 forbids.
    """
    return json.dumps(
        {
            "entries": [_audit_entry_dict(entry) for entry in page.entries],
            "total": page.total,
            "limit": page.limit,
            "truncated": page.truncated,
        }
    )


def format_audit_truncation_notice(page: AuditListPage) -> str | None:
    """Return a one-line truncation warning, or ``None`` when the page is whole.

    arch-003: without this an admin sees only the most-recent ``limit`` events
    and cannot tell that older matches were dropped. The notice reports the cap
    and the true total and points at the levers (``--since`` / ``--type``) that
    narrow the window toward older entries.
    """
    if not page.truncated:
        return None
    return (
        f"note: showing the most recent {page.limit} of {page.total} matching "
        "audit events; older entries were omitted -- narrow the window with "
        "--since or filter with --type to reach them"
    )


def format_audit_event_text(entry: AuditEntry) -> str:
    fields = _audit_entry_dict(entry)
    width = max(len(key) for key in fields)
    return "\n".join(
        f"{key.ljust(width)}  {'' if value is None else value}" for key, value in fields.items()
    )


def format_audit_event_json(entry: AuditEntry) -> str:
    return json.dumps(_audit_entry_dict(entry))
