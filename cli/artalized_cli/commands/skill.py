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

"""``artalized skill generate``: write the project's assistant skill (REQ-CLI-032).

The skill is one ``SKILL.md`` under the owning repository's ``.claude/skills/artalized/`` that lets
a chat agent launch, follow and steer the project's pipelines. Its catalog comes only from the
``list_pipelines`` server message; the server rewrites the file when the catalog changes.

While the catalog carries the supervision pipeline, a second file,
``.claude/skills/artalized-supervise/SKILL.md`` (REQ-CLI-035), is written beside it; it is removed
again when the pipeline leaves the catalog.
"""

import asyncio
import sys
from argparse import Namespace
from collections.abc import Callable
from pathlib import Path
from typing import TextIO

from artalized_cli.client import (
    ConnectionStatus,
    NotConnectedError,
    RequestCapableClient,
    ServerClient,
)
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.config import Config
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.project_registration import ProjectRegistrationError, resolve_git_toplevel
from artalized_cli.skill_catalog import CatalogReadError, fetch_project_catalog
from artalized_pipeline.agent_skill import (
    render_skill,
    render_supervision_skill,
    write_skill,
    write_supervision_skill,
)

ClientFactory = Callable[[Config], RequestCapableClient]


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


async def _orchestrate(
    probe: Path,
    repo_root: str | None,
    client: RequestCapableClient,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME
    try:
        catalog = await fetch_project_catalog(client, probe, repo_root)
    except CatalogReadError as exc:
        print(f"error[list_failed]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except NotConnectedError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError:
        print("error[server_timeout]: server did not answer the catalog request", file=stderr)
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()

    if catalog.workspace is None:
        print(
            f"error[no_project]: no registered Artalized project contains {probe}; "
            "register it with `artalized project add`",
            file=stderr,
        )
        return EXIT_INPUT
    destination = write_skill(Path(catalog.workspace), render_skill(catalog.entries))
    supervision_destination = write_supervision_skill(
        Path(catalog.workspace), render_supervision_skill(catalog.entries)
    )
    written = [str(destination)]
    if supervision_destination is not None:
        written.append(str(supervision_destination))
    print(f"Wrote {' and '.join(written)} ({len(catalog.entries)} pipelines)", file=stdout)
    return EXIT_OK


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    try:
        toplevel = resolve_git_toplevel(Path(getattr(args, "path", ".")))
    except ProjectRegistrationError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_INPUT
    client = (client_factory or _default_client_factory)(config)
    repo_root = gather_invocation_context().get("repo_root")
    return asyncio.run(_orchestrate(toplevel, repo_root, client, stdout=stdout, stderr=stderr))
