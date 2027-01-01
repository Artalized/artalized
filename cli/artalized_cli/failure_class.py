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

"""Render a failed node's failure class beside its cause (REQ-PIPELINE-113).

The server returns a failed node's composed diagnostic as the JSON string the
engine persisted. This module reads only the class and cause out of it, so
``art`` names the class the same way the run view does.
"""

import json


def failure_class_line(raw_failure_diagnostic: object) -> str | None:
    """Return ``failure_class: <class> -- <cause>`` for a persisted diagnostic.

    Returns ``None`` when the diagnostic is absent, is not a JSON object, or
    predates the failure class, so callers print nothing extra for those rows.
    """
    line: str | None = None
    if isinstance(raw_failure_diagnostic, str) and raw_failure_diagnostic:
        try:
            payload = json.loads(raw_failure_diagnostic)
        except (json.JSONDecodeError, ValueError):
            payload = None
        failure_class = payload.get("failure_class") if isinstance(payload, dict) else None
        if isinstance(failure_class, str) and failure_class:
            cause = payload.get("configuration_finding_detail")
            line = f"failure_class: {failure_class}"
            if isinstance(cause, str) and cause:
                line += f" -- {cause}"
    return line
