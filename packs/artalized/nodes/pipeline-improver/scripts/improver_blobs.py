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

"""Resolve node-history blob references in recorded node outputs (REQ-SERVER-039).

The engine stores a node output at or above its size threshold as
`blob:sha256:<hex>` and keeps the text in `<state.db dir>/blobs/<hex[:2]>/<hex>`.
These scripts read `node_runs.output` straight from a private state database, so
they must resolve such a reference themselves. Stdlib only: the improver scripts
run under the sandbox's bare interpreter and cannot import the engine package;
the layout mirrored here is `artalized_pipeline.history_blobs`.
"""

from __future__ import annotations

import re
from pathlib import Path

_BLOB_REFERENCE = re.compile(r"^blob:sha256:([0-9a-f]{64})$")


def resolve_output_text(db_path: str | Path, stored: str | None) -> str | None:
    """Return the text *stored* points at, or *stored* itself when inline or the blob is gone."""
    match = _BLOB_REFERENCE.match(stored) if isinstance(stored, str) else None
    if match is None:
        return stored
    digest = match.group(1)
    blob_file = Path(db_path).parent / "blobs" / digest[:2] / digest
    try:
        return blob_file.read_text(encoding="utf-8")
    except OSError:
        return stored
