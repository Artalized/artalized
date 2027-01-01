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
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from artalized_pipeline.config_root import default_config_root


class PipelineStatus(str, Enum):
    REGISTERED = "registered"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"


class HitLStatus(str, Enum):
    PENDING = "pending"
    SURFACED = "surfaced"
    RESOLVED = "resolved"


@dataclass
class PipelineRecord:
    id: str
    workspace_path: str
    pipeline_config: str
    status: PipelineStatus
    retry_count: int
    max_retries: int
    last_error: str | None
    pid: int | None
    scheduled_at: str | None
    created_at: str
    updated_at: str
    # Registrant identity captured at registration time, used by startup
    # re-validation to replay the registration-policy check with no live
    # connection (REQ-SERVER-027 AC-007). ``registrant_via_localhost`` records
    # whether registration was granted via localhost trust so owner-trust is
    # preserved across restarts. ``quarantined`` flags a pipeline whose
    # registrant no longer satisfies the active policy: it is retained and
    # refused execution until re-authorized, never destroyed.
    registrant_subject: str | None = None
    registrant_email: str | None = None
    registrant_via_localhost: bool = False
    quarantined: bool = False
    # ``retired`` hides a registration from the observable pipeline list without
    # destroying it. Pack re-installation retires the registrations of pipelines
    # the new pack version no longer ships; the row survives so its run history,
    # HITL items and node messages stay readable, and so a pipeline that returns
    # in a later pack version reclaims its original identity.
    retired: bool = False
    # The pack this pipeline was installed from (e.g. ``artalized/demo``), or
    # ``None`` when it was registered outside any pack -- directly via
    # `register_pipeline`, or from a workspace-local config under
    # `.artalized/pipelines/`. Set exactly once, by the installer, at
    # registration time (REQ-SERVER-033 AC-003): it is server-side provenance
    # of how the registration came to exist, never a value a caller can name on
    # a later request, which is what makes it usable as an authorization
    # target for a pack-qualified grant.
    pack: str | None = None
    # Why a retired registration was retired and what replaces it, shown wherever the retired
    # state is reported (REQ-EXTENSION-138 AC 3). ``None`` for a row retired without a message.
    retired_message: str | None = None

    @staticmethod
    def new(
        workspace_path: str,
        pipeline_config: str,
        max_retries: int = 3,
        *,
        registrant_subject: str | None = None,
        registrant_email: str | None = None,
        registrant_via_localhost: bool = False,
        pack: str | None = None,
    ) -> "PipelineRecord":
        now = utcnow()
        return PipelineRecord(
            id=str(uuid.uuid4()),
            workspace_path=workspace_path,
            pipeline_config=pipeline_config,
            status=PipelineStatus.REGISTERED,
            retry_count=0,
            max_retries=max_retries,
            last_error=None,
            pid=None,
            scheduled_at=None,
            created_at=now,
            updated_at=now,
            registrant_subject=registrant_subject,
            registrant_email=registrant_email,
            registrant_via_localhost=registrant_via_localhost,
            quarantined=False,
            retired=False,
            pack=pack,
        )


class ProjectCollisionError(ValueError):
    """Raised when a project save would violate a UNIQUE constraint.

    The `field` attribute names the colliding column (`name` or `workspace_path`)
    so callers — including the WebSocket layer — can surface a structured error
    to the client identifying which payload field was the duplicate.
    """

    def __init__(self, field: str, value: str) -> None:
        super().__init__(f"Project {field} already exists: {value!r}")
        self.field = field
        self.value = value


@dataclass
class Project:
    id: str
    name: str
    workspace_path: str
    created_at: str
    updated_at: str
    # The session user_sub captured at registration time. Used by the UI to
    # gate write-access on the agent thread (REQ-UI-013 owner-only rule).
    # Nullable so legacy rows registered before owner_id existed remain
    # readable; the UI treats null as "ownership unknown" and read-only.
    owner_id: str | None = None
    # How `.artalized/` is kept out of git: "tracked" (default, nothing
    # written) or "local-exclude" (entry in the repo-local info/exclude).
    # Set once at registration and never switched afterwards.
    ignore_mode: str = "tracked"
    # Where the project's configuration lives. Empty means the default
    # `<workspace_path>/.artalized`; set once at registration, never changed.
    config_root: str = ""

    def __post_init__(self) -> None:
        if not self.config_root:
            self.config_root = str(default_config_root(self.workspace_path))

    @staticmethod
    def new(
        name: str,
        workspace_path: str,
        owner_id: str | None = None,
        ignore_mode: str = "tracked",
        config_root: str = "",
    ) -> "Project":
        now = utcnow()
        return Project(
            id=str(uuid.uuid4()),
            name=name,
            workspace_path=workspace_path,
            created_at=now,
            updated_at=now,
            owner_id=owner_id,
            ignore_mode=ignore_mode,
            config_root=config_root,
        )


@dataclass
class HitLItem:
    id: str
    pipeline_id: str
    content: str
    status: HitLStatus
    # Reserved for REQ-SERVER-022 draft-commit hook; not written by current handlers.
    response: str | None
    created_at: str
    updated_at: str
    run_id: str | None = None
    node_run_id: str | None = None
    node_label: str | None = None
    turn_index: int = 0
    # REQ-SERVER-009: optional structured prompt content (choice/file_ref/image
    # blocks) attached alongside the free-form `content` text. `None` for
    # every v1 text-only item, preserving backward compatibility.
    content_blocks: list[dict] | None = None
    # REQ-CLI-035: True for a turn the engine re-asked after refusing a choice answer.
    reprompt: bool = False
    # REQ-CLI-037: the answer the gate recommends and the reason; None when it offers none.
    recommended: str | None = None
    recommended_reason: str | None = None
    # The subject of the account that resolved the turn; None while it is open, for a turn that
    # nobody answered, and for one answered before this was recorded.
    answered_by: str | None = None

    @staticmethod
    def new(
        pipeline_id: str,
        content: str,
        *,
        run_id: str | None = None,
        node_run_id: str | None = None,
        node_label: str | None = None,
        turn_index: int = 0,
        content_blocks: list[dict] | None = None,
    ) -> "HitLItem":
        now = utcnow()
        return HitLItem(
            id=str(uuid.uuid4()),
            pipeline_id=pipeline_id,
            content=content,
            status=HitLStatus.PENDING,
            response=None,
            created_at=now,
            updated_at=now,
            run_id=run_id,
            node_run_id=node_run_id,
            node_label=node_label,
            turn_index=turn_index,
            content_blocks=content_blocks,
        )


class ThreadType(str, Enum):
    # Single per-node thread (REQ-UI-050). The former `side_channel` value and
    # the two-thread model (REQ-SERVER-010/011) were removed: a node has one
    # thread, the HITL conversation the agent reads from.
    AGENT = "agent"


@dataclass
class NodeMessage:
    id: str
    pipeline_id: str
    node_label: str
    thread_type: ThreadType
    author_id: str
    content: str
    created_at: str

    @staticmethod
    def new(
        pipeline_id: str,
        node_label: str,
        thread_type: ThreadType,
        author_id: str,
        content: str,
    ) -> "NodeMessage":
        return NodeMessage(
            id=str(uuid.uuid4()),
            pipeline_id=pipeline_id,
            node_label=node_label,
            thread_type=thread_type,
            author_id=author_id,
            content=content,
            created_at=utcnow(),
        )


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class DraftType(str, Enum):
    """Discriminator for the HITL draft artifact union (REQ-SERVER-022 AC-001)."""

    VARIABLES = "variables"
    FILE = "file"
    JSON_BLOB = "json_blob"


class DraftValidationError(ValueError):
    """Raised when a draft payload fails type/shape validation."""


@dataclass
class Draft:
    """Discriminated-union draft artifact for HITL nodes (REQ-SERVER-022 AC-001).

    The TRD "HITL Draft Artifact" section is the canonical schema reference.
    ``payload`` carries the variant-specific fields; ``Draft.to_wire()`` produces
    the on-the-wire JSON object (``type`` + variant fields flattened).
    """

    type: DraftType
    payload: dict[str, Any]
    node_run_id: str
    pipeline_id: str
    updated_at: str

    @staticmethod
    def from_wire(node_run_id: str, pipeline_id: str, wire: dict[str, Any]) -> "Draft":
        """Build a Draft from an on-the-wire JSON object, validating the shape.

        Raises:
            DraftValidationError: When ``type`` is missing/unknown or the variant
                payload does not satisfy the rules in the TRD HITL Draft Artifact
                section.
        """
        raw_type = wire.get("type")
        if raw_type not in {dt.value for dt in DraftType}:
            raise DraftValidationError(
                f"draft 'type' must be one of variables|file|json_blob, got {raw_type!r}"
            )
        draft_type = DraftType(raw_type)

        if draft_type is DraftType.VARIABLES:
            variables = wire.get("variables")
            if not isinstance(variables, dict):
                raise DraftValidationError(
                    "draft type=variables requires 'variables' to be a JSON object"
                )
            payload = {"variables": variables}
        elif draft_type is DraftType.FILE:
            path = wire.get("path")
            if not isinstance(path, str) or not path.strip():
                raise DraftValidationError("draft type=file requires 'path' (non-empty string)")
            mime_type = wire.get("mime_type")
            if mime_type is not None and not isinstance(mime_type, str):
                raise DraftValidationError(
                    "draft type=file 'mime_type' must be a string when present"
                )
            payload = {"path": path, "mime_type": mime_type}
        else:  # DraftType.JSON_BLOB
            if "blob" not in wire:
                raise DraftValidationError("draft type=json_blob requires 'blob' (any JSON value)")
            payload = {"blob": wire["blob"]}

        return Draft(
            type=draft_type,
            payload=payload,
            node_run_id=node_run_id,
            pipeline_id=pipeline_id,
            updated_at=utcnow(),
        )

    def to_wire(self) -> dict[str, Any]:
        """Serialise to the on-the-wire JSON object (``type`` + variant fields)."""
        return {"type": self.type.value, **self.payload}

    def payload_json(self) -> str:
        """Serialise the variant payload for SQLite storage."""
        return json.dumps(self.payload, sort_keys=True)


@dataclass
class ChatMessage:
    """A message in a run-scoped global chat thread (REQ-SERVER-020).

    Per-node thread messages are read on-demand from ``hitl_items`` at API time
    and are never projected into this table (single source of truth per TRD).
    ``id`` is a SQLite auto-increment integer; comparisons ``id > cursor`` are
    used for cursor-based pagination and unread-count computation.
    """

    id: int
    run_id: str
    thread_kind: str
    node_run_id: str | None
    author_user_id: str | None
    body: str
    created_at: str


@dataclass
class AuditEvent:
    """A security-relevant event persisted to the audit trail.

    The schema is designed to accommodate future event types (REQ-SERVER-012
    and beyond). The former boundary_violation producer (REQ-SERVER-011) was
    removed with the side-channel model (REQ-UI-050).

    ``node_id`` names a pipeline node and is populated only by events that
    concern one. ``reason`` is the free-standing decision code an authorization
    event records (for example ``capability_not_granted``); giving it its own
    column keeps the trail queryable by reason without reinterpreting a column
    that means something else.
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


@dataclass
class AllowlistEntryRow:
    """One persisted row in a project's visibility allowlist.

    ``subject`` is the bound Google subject, ``None`` until the participant has
    authenticated (REQ-CLI-009's binding step is future work; entries are matched
    by ``email`` for now). ``access`` is the write-permission level layered on top
    of the visibility allowlist (``read-only`` | ``read-write``).
    """

    project_id: str
    email: str
    subject: str | None
    access: str
    added_at: str


@dataclass
class AddonIdentityRow:
    """One identity in the add-on namespace -- the connect-time add-on allowlist.

    ``identity`` is the verified identity string an add-on authenticates as (the
    email claim of its verified token). Presence of this row is what makes a
    connection an *add-on principal*: the classification is server-side data, not
    a client-declared flag, so an add-on cannot escape the grant model by
    omitting the flag. ``label`` is an operator-facing name for the add-on.

    ``withdrawn_at`` separates the two states a row can be in, which is what
    keeps the add-on namespace disjoint from the first-party account namespace:

    - ``None`` -- *active*. The identity may connect as an add-on, confined to
      its grants.
    - a timestamp -- *withdrawn*. The identity may not connect at all, as an
      add-on or as a first-party user, until an operator releases it. The row
      survives withdrawal on purpose: without it the server could not tell a
      withdrawn add-on apart from an ordinary account, and the withdrawn add-on
      would return one reconnect later as an unconfined first-party principal.

    ``manifest`` is the add-on's stored capability *request* as canonical JSON,
    or ``None`` when it was registered without one. It is never read by an
    authorization decision -- the operator reads it next to the grants the
    identity actually holds, and grants stay an explicit operator action.
    """

    identity: str
    label: str
    added_at: str
    withdrawn_at: str | None = None
    manifest: str | None = None
    publisher_id: str | None = None
    publisher_name: str | None = None


@dataclass
class AddonGrantRow:
    """One capability grant held by an add-on identity.

    A grant is the durable authorization record: it names a ``capability``
    (``read`` | ``trigger`` | ``write``), the ``scope`` it applies to -- a
    project id, or ``*`` for every workspace -- and an optional ``pack``
    qualifier. Grants are looked up live on every request, so revoking one
    denies the add-on's very next request without any cache to invalidate and
    without waiting for a token to expire.

    ``pack`` is ``""`` (``capabilities.NO_PACK``) for an unqualified grant,
    which keeps exactly the meaning a grant had before the qualifier existed
    (REQ-SERVER-033 AC-001): it covers any target regardless of pack
    provenance. A non-empty ``pack`` narrows the grant to targets that carry
    that pack's provenance and nothing else. ``pack`` is part of the row's
    identity alongside ``capability`` and ``scope``, so one identity may hold
    an unqualified grant and one or more pack-qualified grants for the same
    capability and scope at once.
    """

    identity: str
    capability: str
    scope: str
    granted_at: str
    pack: str = ""


@dataclass
class PackCapabilityGrantRow:
    """One sandbox capability grant held by a pack (REQ-SECURITY-004).

    A different grant subject than ``AddonGrantRow``: the principal here is the
    *pack* an ``agent`` node's pipeline was installed from, not a connected
    add-on identity, so there is no ``identity``/``scope`` dimension -- only
    which pack, holding which sandbox capability (currently only
    ``oauth_session``, see ``capabilities.PackSandboxCapability``).

    ``pack`` is ``""`` (``capabilities.NO_PACK``) for an unqualified grant,
    which covers any target pack including a workspace-local pipeline with no
    pack provenance at all -- the same covering rule ``AddonGrantRow.pack``
    uses (``addons.py::_pack_covers``). A non-empty ``pack`` narrows the grant
    to that exact pack and nothing else, so granting one named pack never
    implicitly extends to any other.
    """

    pack: str
    capability: str
    granted_at: str
