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

"""Builder for the throwaway, non-editable ``artalized-engine`` venv the
sandbox-granted engine executable proofs put first on the worker's ``PATH``."""

import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]


def build_non_editable_engine_venv(venv_root: Path) -> Path:
    """Build a throwaway, non-editable venv installing this checkout's
    ``artalized-packs`` and ``artalized-pipeline``, and return its ``bin/`` dir.

    The enforced editor-fix-helper proof (REQ-SECURITY-010) grants its ``apply``
    node the ``artalized-engine`` executable. The sandbox resolves that grant with
    ``shutil.which`` against the worker's ``PATH`` and refuses it when the
    resolved executable lives in an *editable* install
    (``SandboxUnsupportedExecutableError``), which every ``uv sync`` dev
    worktree and the CI job are. Putting this venv's ``bin/`` first on the
    worker's ``PATH`` makes the granted executable a regular install, while the
    worker itself stays on the editable dev install.

    The console script is left as uv wrote it: the sandbox follows uv's
    ``#!/bin/sh`` trampoline itself (``_sh_wrapper_interpreter``). A missing
    ``uv`` or a failed build raises ``RuntimeError`` carrying uv's stderr -- never
    a skip -- so a broken setup cannot pass as a skipped proof.

    ``--no-sources`` ignores ``pipeline/pyproject.toml``'s dev-only
    ``[tool.uv.sources]`` override, which would otherwise install
    ``artalized-packs`` editable even though it is passed here as a plain path.
    """
    _run_uv(["uv", "venv", str(venv_root), "--python", "3.12"])
    interpreter = venv_root / "bin" / "python3.12"
    _run_uv(
        [
            "uv",
            "pip",
            "install",
            "--no-sources",
            "--python",
            str(interpreter),
            str(_REPO_ROOT / "packs-dist"),
            str(_REPO_ROOT / "pipeline"),
        ]
    )
    return venv_root / "bin"


def _run_uv(command: list[str]) -> None:
    """Run one ``uv`` command, raising ``RuntimeError`` with its stderr on any failure."""
    try:
        subprocess.run(command, check=True, capture_output=True, text=True)
    except FileNotFoundError as error:
        raise RuntimeError(
            f"cannot build the non-editable engine venv: uv is not installed ({error})"
        ) from error
    except subprocess.CalledProcessError as error:
        raise RuntimeError(f"`{' '.join(command)}` failed:\n{error.stderr}") from error
