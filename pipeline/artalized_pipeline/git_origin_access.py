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

"""Assemble a script node's access to the workspace origin through the git broker (REQ-SECURITY-012).

The origin is the URL captured when the run started. A node holding a conveyed ``publish_branch`` or
``fetch_origin`` grant gets a broker on its own resource stack, so it stops with the node; every other
node gets the refusing helper, so its git access fails with a named refusal rather than a bare SSH
failure. The runner calls :func:`apply_git_origin_access` once per script node, beside its git-signing
grant, and receives the execution inputs the node runs with. Nothing SSH-related is ever bound or injected.
"""

import contextlib
import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

from . import git_publish_broker
from .git_broker_conveyance import brokered_conveyance, refusing_conveyance
from .github_origin import GITHUB_CLI, REPOSITORY_ENV_VAR, github_repository
from .identity import IdentityStore
from .node_capabilities import (
    ConveyedCapabilities,
    NodeCapabilities,
    origin_access_refusal,
    publish_refusal_message,
    resolved_branch_problem,
)


class OriginAccessError(Exception):
    """The node's origin access cannot be assembled; the message names the node and the cause."""


@dataclass(frozen=True)
class GitOriginAccessAdditions:
    """A script node's execution inputs after origin access is applied to them."""

    env: dict[str, str]
    executables: dict[str, Path]
    writable_paths: tuple[Path, ...]
    socket_binds: dict[Path, Path]


def declared_branch_problem(branch: str) -> str | None:
    """Return why the resolved ``branch`` cannot be the one published branch, or ``None``."""
    problem = resolved_branch_problem(branch)
    if problem is None and git_publish_broker.host_rejects_branch_name(branch):
        problem = f"{branch!r} is not a valid branch name under git's rules"
    return problem


def _captured_origin_url(node_id: str, db_path: "Path | None", run_id: "str | None") -> str | None:
    """Return the workspace origin captured for the run, or ``None`` when it has none.

    A run without a database or a run id has no origin to reach. A database fault is raised, never
    folded into ``None``, so a broken store is not reported as a node that holds no access.
    """
    if db_path is None or run_id is None or not db_path.is_file():
        return None
    try:
        return IdentityStore(db_path).get_run_origin_url(run_id)
    except sqlite3.Error as error:
        raise OriginAccessError(
            f"Node '{node_id}': the run's captured workspace origin could not be read: {error}"
        ) from error


def _github_cli_environment(
    conveyed: ConveyedCapabilities, origin_url: str, env: Mapping[str, str]
) -> dict[str, str]:
    """Name the origin's repository for a node that runs ``gh``, which cannot read it from the rewritten remote.

    A node that works in other repositories is left alone: the variable outranks the remotes of every checkout.
    """
    if GITHUB_CLI not in conveyed.executables or conveyed.repositories or REPOSITORY_ENV_VAR in env:
        return {}
    repository = github_repository(origin_url)
    return {REPOSITORY_ENV_VAR: repository} if repository is not None else {}


def apply_git_origin_access(
    *,
    node_id: str,
    node_capabilities: NodeCapabilities | None,
    conveyed: ConveyedCapabilities,
    resources: contextlib.ExitStack,
    env: Mapping[str, str],
    executables: Mapping[str, Path],
    db_path: "Path | None",
    run_id: "str | None",
    open_scratch_dir: Callable[[], contextlib.AbstractContextManager[Path]],
    exec_cwd: Path,
) -> GitOriginAccessAdditions:
    """Route the node's access to the workspace origin through the engine's git broker.

    A run without a captured origin has nothing to broker and the node is left untouched.

    Args:
        node_id: The node the access is assembled for, named in every refusal.
        node_capabilities: The node's declared capabilities, for the refusal text.
        conveyed: The capabilities that survived operator policy.
        resources: The node's resource stack; the broker and the scratch directory stop with it.
        env: The node's environment so far.
        executables: The node's executables so far.
        db_path: The run database holding the captured origin.
        run_id: The run whose captured origin applies.
        open_scratch_dir: Opens a fresh scratch directory for the node on demand.
        exec_cwd: The workspace the broker's ancestry checks borrow objects from.

    Raises:
        OriginAccessError: The declared branch does not resolve to one valid branch name, the origin
            URL uses a transport the broker does not support, or the captured origin cannot be read.
            Raised before the node starts.
    """
    origin_url = _captured_origin_url(node_id, db_path, run_id)
    additions = GitOriginAccessAdditions(
        env=dict(env), executables=dict(executables), writable_paths=(), socket_binds={}
    )
    if origin_url is None:
        return additions

    remote = f"origin ({git_publish_broker.redact_origin(origin_url)})"
    publish = conveyed.publish_branch
    if publish is not None:
        problem = declared_branch_problem(publish.branch)
        if problem is not None:
            raise OriginAccessError(
                publish_refusal_message(
                    node_id, remote, f"capabilities.publish_branch: {problem}", publish.branch
                )
            )

    scratch_dir = resources.enter_context(open_scratch_dir())
    if conveyed.reads_origin:
        try:
            broker = git_publish_broker.GitPublishBroker(
                node_id=node_id,
                origin_url=origin_url,
                workspace=exec_cwd,
                scratch_dir=scratch_dir,
                branch=publish.branch if publish is not None else None,
                force=publish.force if publish is not None else False,
                force_withheld=conveyed.publish_force_withheld,
            )
        except git_publish_broker.UnsupportedOriginError as error:
            raise OriginAccessError(
                publish_refusal_message(
                    node_id, remote, str(error), publish.branch if publish else None
                )
            ) from error
        resources.enter_context(broker)
        conveyance = brokered_conveyance(broker.socket_path, origin_url)
    else:
        refusal = origin_access_refusal(node_id, remote, node_capabilities, conveyed)
        conveyance = refusing_conveyance(scratch_dir, origin_url, refusal or "")
    return GitOriginAccessAdditions(
        env={
            **conveyance.merged_env(env),
            **_github_cli_environment(conveyed, origin_url, env),
        },
        executables={**executables, **conveyance.executables},
        writable_paths=conveyance.writable_paths,
        socket_binds=dict(conveyance.socket_binds),
    )
