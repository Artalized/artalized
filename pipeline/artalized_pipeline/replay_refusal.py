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

"""The refusal a replay request raises before any run, row or file exists (REQ-PIPELINE-108).

Lives in its own module so the preflight and the environment code can both
raise it without importing each other. `replay_preflight` re-exports it.
"""

#: Every `reason_code` a replay can be refused with.
REFUSAL_CODES = (
    "no_replay_snapshot",
    "snapshot_pruned",
    "structural_node",
    "external_without_recorded_responses",
    "source_not_terminal",
    "workspace_diff_not_applicable",
    "workspace_commit_unavailable",
    "patch_not_applicable",
)


class ReplayRefused(Exception):
    """A replay that cannot run, with a stable machine code and a human reason."""

    def __init__(self, reason_code: str, reason: str) -> None:
        super().__init__(f"{reason_code}: {reason}")
        self.reason_code = reason_code
        self.reason = reason
