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

"""Autonomous Pipeline Monitor patch-field allowlist (REQ-PLATFORM-030).

The requirement's resolved Open Question #3 ("Scope of autonomous patches")
bounds a monitor-applied config patch to prompt text + model selection only —
DAG structure stays proposal-only (supervised) regardless of the monitor's
confidence. This module is the single declaration of that allowlist, used by
both the "not-yet-started node" path
(`pipeline/artalized_pipeline/engine.py::MONITOR_PATCHABLE_NODE_FIELDS`,
duplicated there per the pipeline/server two-writer convention since the
engine package cannot import this server-only module) and the
"currently-running node" path (`debug_patch.py`, this package).

Deliberately an ALLOWLIST, not the BLOCKLIST `_STRUCTURAL_NODE_CONFIG_FIELDS`
in `api.py` uses for `patch_and_resume` (REQ-PIPELINE-073): a structural DAG
field can never reach a node's config through the monitor's path regardless
of what a caller supplies, by construction rather than by enumeration.
"""

# Kept in sync by convention with
# `pipeline/artalized_pipeline/engine.py::MONITOR_PATCHABLE_NODE_FIELDS` — see
# that constant's docstring for the cross-reference. Both are the same value;
# duplicated (not imported) because the pipeline and server packages are
# independent Python projects that integrate only through the CLI/subprocess
# and MCP-tool contracts, never a direct import.
MONITOR_PATCHABLE_FIELDS: frozenset[str] = frozenset({"model", "additional_context"})


def disallowed_patch_fields(patch: dict) -> list[str]:
    """Return the keys of `patch` that fall outside `MONITOR_PATCHABLE_FIELDS`.

    An empty list means the patch is entirely composed of allowlisted fields
    (including the trivial case of an empty patch). Callers reject the patch
    outright when this is non-empty — the allowlist is a hard boundary, not a
    filter that silently drops the offending keys at this layer (the engine's
    own consumption of `pending_node_patches`, by contrast, drops disallowed
    keys defensively as a second line of defense — see
    `engine.py::_apply_pending_monitor_patch`).
    """
    return sorted(key for key in patch if key not in MONITOR_PATCHABLE_FIELDS)
