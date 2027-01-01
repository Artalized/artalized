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
"""Pipeline-edit helpers shared by the pipeline improver and the editor fix helper."""

from __future__ import annotations

import difflib
import subprocess
from pathlib import Path
from typing import Any


def is_supervision_node(node: dict[str, Any]) -> bool:
    """Whether a person answers at this node: a review gate, or an interactive node of any type."""
    return node.get("type") == "review" or bool(node.get("interactive"))


def unified_diff_from_text(
    before_text: str,
    after_text: str,
    *,
    fromfile: str,
    tofile: str,
) -> str:
    """Unified diff between two in-memory texts; never touches the filesystem."""
    return "".join(
        difflib.unified_diff(
            before_text.splitlines(keepends=True),
            after_text.splitlines(keepends=True),
            fromfile=fromfile,
            tofile=tofile,
        )
    )


def unified_diff_text(
    before_path: str | Path,
    after_path: str | Path,
    *,
    fromfile: str | None = None,
    tofile: str | None = None,
) -> str:
    """Unified diff between the live and scratch versions of a file.

    ``fromfile``/``tofile`` default to the real paths (for the human-facing
    report), but a caller hashing this text into a cross-session signature
    must pass fixed, path-independent labels instead -- a scratch path embeds
    a per-run id that differs every session even for an identical change.
    """
    return unified_diff_from_text(
        Path(before_path).read_text(encoding="utf-8"),
        Path(after_path).read_text(encoding="utf-8"),
        fromfile=fromfile or str(before_path),
        tofile=tofile or str(after_path),
    )


def revalidate_pipeline(target_path: str | Path, workspace: str | Path) -> tuple[bool, str]:
    """Run ``artalized-engine review`` on a pipeline; return ``(ok, report)``.

    Never raises: a missing engine or a failing review yields ``(False, ...)``
    so each caller decides whether the failure is fatal.
    """
    try:
        completed = subprocess.run(
            ["artalized-engine", "review", str(target_path), "--workspace", str(workspace), "--format", "json"],
            capture_output=True, text=True, check=False,
        )
    except OSError as error:
        return False, f"could not run artalized-engine: {error}"
    report = completed.stdout if completed.returncode == 0 else f"{completed.stdout}\n{completed.stderr}"
    return completed.returncode == 0, report
