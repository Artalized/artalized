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

"""Shared request builders for the server-instance-wide workspace settings.

The ``art workspace multi-user-write`` command group controls and reports the
single server-instance-wide multi-user-write toggle. The toggle carries no
``project_id`` — it is a server-wide setting, distinct from the per-project
allowlist access metadata. Routing the subcommand surface through these builders
keeps the wire payloads in one place.
"""

from dataclasses import dataclass

# Response types the CLI awaits, paired with their requests. ``error`` is
# included so the same call resolves both success and structured rejection.
SET_RESPONSE_TYPES: tuple[str, ...] = ("workspace_multi_user_write_set_ok", "error")
STATUS_RESPONSE_TYPES: tuple[str, ...] = ("workspace_multi_user_write", "error")


@dataclass(frozen=True)
class MultiUserWriteStatus:
    """Decoded ``workspace_multi_user_write`` status response."""

    enabled: bool
    active_mode: str
    effective: bool


def build_set_request(enabled: bool) -> dict:
    return {
        "type": "workspace_multi_user_write_set",
        "enabled": enabled,
    }


def build_status_request() -> dict:
    return {
        "type": "workspace_multi_user_write_status",
    }


def parse_status_response(payload: dict) -> MultiUserWriteStatus:
    return MultiUserWriteStatus(
        enabled=bool(payload.get("enabled", False)),
        active_mode=str(payload.get("active_mode", "")),
        effective=bool(payload.get("effective", False)),
    )
