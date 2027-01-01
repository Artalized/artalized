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

"""The live pipeline catalog of the caller's project, read through public server messages.

REQ-CLI-032. ``artalized skill generate`` and ``artalized doctor`` both need the catalog the
generated skill is built from; reading it here, from one ``list_pipelines`` request, keeps their
answers identical to what the server wrote.
"""

from pathlib import Path
from typing import NamedTuple

from artalized_cli.client import RequestCapableClient
from artalized_cli.project_scope import owning_workspace, project_pipelines
from artalized_pipeline.agent_skill import CatalogEntry, catalog_from_pipelines

_LIST_RESPONSE_TYPES: tuple[str, ...] = ("pipelines_list", "error")

# The catalog request makes the server read every pipeline file, so it gets the longer wait
# the whole-registry listing behind a not-found hint gets.
CATALOG_TIMEOUT_SECONDS: float = 30.0


class CatalogReadError(Exception):
    """The server refused or could not answer the catalog request."""


class ProjectCatalog(NamedTuple):
    """The caller's owning workspace (``None`` when it has none) and its launchable entries."""

    workspace: str | None
    entries: list[CatalogEntry]


async def fetch_project_catalog(
    client: RequestCapableClient, probe: Path, repo_root: str | None = None
) -> ProjectCatalog:
    """Read the launchable catalog of the project that owns ``probe``.

    Raises:
        CatalogReadError: When the server answers the ``list_pipelines`` request with an error.
        TimeoutError: When the server does not answer in time.
    """
    response = await client.request(
        {"type": "list_pipelines", "catalog": True},
        expected_types=_LIST_RESPONSE_TYPES,
        timeout=CATALOG_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        raise CatalogReadError(response.get("message", "failed to list pipelines"))
    pipelines = response.get("pipelines", [])
    owner = owning_workspace([p.get("workspace_path", "") for p in pipelines], probe, repo_root)
    return ProjectCatalog(owner, catalog_from_pipelines(project_pipelines(pipelines, owner)))
