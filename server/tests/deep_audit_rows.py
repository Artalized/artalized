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

"""Seeds a stored deep verdict without running an auditor session (REQ-PIPELINE-152)."""

from artalized_server.audit_verdicts import DeepVerdict
from artalized_server.run_monitor import RunMonitorStore
from tests.legacy_audit_rows import audit_verdict_row_to_dict


def insert_deep_verdict(
    store: RunMonitorStore,
    deep_audit_id: str,
    node_run_ids: list[str],
    scope: str,
    verdict: str = "pass",
    *,
    definition_hash: str,
    **fields: str,
) -> dict:
    """Record a session that gave one verdict at scope version 1, and return the verdict's row."""
    store.record_deep_audit_session(
        deep_audit_id,
        "node-identity",
        {},
        node_run_ids=node_run_ids,
        verdicts=[DeepVerdict(scope, 1, verdict, **fields)],
        definition_hash=definition_hash,
    )
    with store.open_read_connection() as conn:
        row = conn.execute(
            "SELECT * FROM node_run_audit_verdicts WHERE deep_audit_id = ? AND scope = ? "
            "ORDER BY rowid DESC LIMIT 1",
            (deep_audit_id, scope),
        ).fetchone()
    return audit_verdict_row_to_dict(row)
