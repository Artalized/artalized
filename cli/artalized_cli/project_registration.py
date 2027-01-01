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

"""Register an unregistered git repository with the server (REQ-CLI-029).

The logic lives apart from argparse so ``artalized project add`` and the ``ai``
first-use flow share one implementation. Registration only sends the public
``add_project`` message with an external config root under
``~/.artalized/projects/<id>/``, so the server deploys into that root and the
repository itself is never written.
"""

import hashlib
import re
import subprocess
from pathlib import Path

from artalized_cli.client import RequestCapableClient

REGISTRATION_TIMEOUT_SECONDS: float = 120.0
_RESPONSE_TYPES: tuple[str, ...] = ("project_added", "error")
_HASH_LENGTH = 8
_FALLBACK_SLUG = "repo"


class ProjectRegistrationError(Exception):
    """A registration step failed; ``code`` is the stable machine-readable reason."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def resolve_git_toplevel(path: Path) -> Path:
    """Return the git toplevel containing ``path``.

    Raises ``ProjectRegistrationError`` (``not_a_git_repository``) when the
    path does not exist or is not inside a git repository.
    """
    not_a_repository = ProjectRegistrationError(
        "not_a_git_repository", f"{path} is not inside a git repository"
    )
    if not path.is_dir():
        raise not_a_repository
    try:
        completed = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        raise ProjectRegistrationError(
            "git_unavailable", f"cannot run git to inspect {path}: {exc}"
        ) from exc
    toplevel_text = completed.stdout.strip()
    if completed.returncode != 0 or not toplevel_text:
        raise not_a_repository
    return Path(toplevel_text)


def config_root_id(toplevel: Path) -> str:
    """Deterministic ``<slug>-<hash>`` id: same repository, same id (D-1).

    The hash of the resolved path keeps two repositories with the same basename
    apart.
    """
    slug = re.sub(r"[^a-z0-9]+", "-", toplevel.name.lower()).strip("-") or _FALLBACK_SLUG
    digest = hashlib.sha256(str(toplevel.resolve()).encode("utf-8")).hexdigest()
    return f"{slug}-{digest[:_HASH_LENGTH]}"


def default_config_root(toplevel: Path, home: Path | None = None) -> Path:
    """The external config root for ``toplevel`` under the user's home directory."""
    base = home if home is not None else Path.home()
    return base / ".artalized" / "projects" / config_root_id(toplevel)


async def _send_add_project(
    client: RequestCapableClient,
    name: str,
    toplevel: Path,
    config_root: Path,
    packs: list[str],
) -> dict:
    return await client.request(
        {
            "type": "add_project",
            "name": name,
            "workspace_path": str(toplevel),
            "config_root": str(config_root),
            "packs": packs,
        },
        expected_types=_RESPONSE_TYPES,
        timeout=REGISTRATION_TIMEOUT_SECONDS,
    )


async def register_project(
    client: RequestCapableClient,
    toplevel: Path,
    *,
    packs: list[str],
    home: Path | None = None,
) -> dict:
    """Register ``toplevel`` and return the server's ``project_added`` reply.

    The project is named after the repository basename. When the server reports
    that name is taken, one retry uses the config-root id, which is unique by
    construction. Any other refusal raises ``ProjectRegistrationError``.
    """
    config_root = default_config_root(toplevel, home)
    reply = await _send_add_project(client, toplevel.name, toplevel, config_root, packs)
    if reply.get("type") == "error" and reply.get("field") == "name":
        reply = await _send_add_project(client, config_root.name, toplevel, config_root, packs)
    if reply.get("type") == "error":
        raise ProjectRegistrationError(
            reply.get("code") or "registration_failed",
            reply.get("message") or "the server refused the registration",
        )
    return reply
