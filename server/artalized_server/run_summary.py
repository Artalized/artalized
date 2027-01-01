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

"""The reduced run record of ``runs.get`` with ``view: summary`` (REQ-CLI-042).

Every list here names what is included. A member added to the full record stays out of the
summary until it is listed, so the summary cannot grow with it unnoticed.
"""

import json
from collections.abc import Iterable

SUMMARY_VIEW = "summary"

_RUN_FIELDS = (
    "id",
    "status",
    "end_message",
    "failure_reason",
    "binding_profile",
    "usage_total",
)
_NODE_RUN_FIELDS = (
    "id",
    "node_id",
    "short_id",
    "node_name",
    "variable_scope",
    "item_key",
    "status",
    "usage",
    "served_model",
)
_FAILURE_DIAGNOSTIC_FIELDS = ("failure_class", "configuration_finding_detail")
_CAPTURED_ENDING_FIELDS = ("end_status", "end_message")
_INTEGRATION_FIELDS = ("status", "pipeline", "integration_run_id", "reason")
_AUDIT_FIELDS = ("status", "status_reason", "progress", "token_cost")
_VERDICT_FIELDS = ("verdict", "cached_verdict")


def summarize_run(run: dict) -> dict:
    """The summary of a run record as ``get_run_with_node_runs`` builds it."""
    return {
        **_pick(run, _RUN_FIELDS),
        "audit": _summarize_audit(run.get("audit")),
        "node_runs": [_summarize_node_run(node_run) for node_run in run.get("node_runs", [])],
    }


def _pick(record: dict, fields: Iterable[str]) -> dict:
    return {field: record[field] for field in fields if field in record}


def _summarize_node_run(node_run: dict) -> dict:
    integration = node_run.get("integration")
    summary = {
        **_pick(node_run, _NODE_RUN_FIELDS),
        "failure_diagnostic": _summarize_failure_diagnostic(node_run.get("failure_diagnostic")),
        "integration": _pick(integration, _INTEGRATION_FIELDS) if integration else None,
    }
    output_detail = _summarize_output_detail(node_run.get("output_detail"))
    if output_detail is not None:
        summary["output_detail"] = output_detail
    return summary


def _summarize_audit(audit: dict | None) -> dict | None:
    if audit is None:
        return None
    return {
        **_pick(audit, _AUDIT_FIELDS),
        "verdicts": [_pick(verdict, _VERDICT_FIELDS) for verdict in audit.get("verdicts", [])],
    }


def _summarize_failure_diagnostic(raw_diagnostic: str | None) -> str | None:
    diagnostic = _json_object(raw_diagnostic)
    return None if diagnostic is None else json.dumps(_pick(diagnostic, _FAILURE_DIAGNOSTIC_FIELDS))


def _summarize_output_detail(raw_detail: str | None) -> str | None:
    """The callee ending a node run captured, or ``None`` when it captured none."""
    detail = _json_object(raw_detail) or {}
    ending = detail.get("captured_ending")
    if not isinstance(ending, dict):
        return None
    return json.dumps(
        {
            **_pick(detail, ("kind",)),
            "captured_ending": _pick(ending, _CAPTURED_ENDING_FIELDS),
        }
    )


def _json_object(raw: str | None) -> dict | None:
    """The JSON object ``raw`` holds, or ``None`` when it holds anything else."""
    try:
        value = json.loads(raw) if raw else None
    except ValueError:
        value = None
    return value if isinstance(value, dict) else None
