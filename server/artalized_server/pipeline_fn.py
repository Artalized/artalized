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

"""Production pipeline_fn callable wired by `server/artalized_server/__main__.py`.

The Artalized server (`artalized-server` package) and the pipeline engine
(`artalized-pipeline` package) are independent Python projects that integrate
only through the CLI/subprocess contract (REQ-SERVER-016 architectural pivot),
not by importing each other's code. Production execution invokes the pipeline
engine as a subprocess via its CLI entry point (`artalized-engine run`).

The callable accepts the same `(pipeline_id, workspace_path, pipeline_config)`
positional arguments the legacy in-process pipeline_fn used, plus the
`run_id` kwarg added in REQ-SERVER-016 so the engine writes node_runs
against the pre-existing runs row that the server's trigger handler
materialised.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

from .config_root import engine_config_root_args
from .dev_config import SANDBOX_MODE_ENV_VAR
from .pack_key_scope import run_start_resolution_scope
from .pack_resolution import pipeline_yaml_path
from .runner import PipelineConfigError, RunProcessRegistry

# Environment variable naming the explicit, configurable `artalized` CLI source.
_ENV_VAR = "ARTALIZED_CLI"

# The colocated pipeline engine's venv bin/, relative to this package. From
# server/artalized_server/pipeline_fn.py: parent=server/artalized_server, parent.parent=server,
# parent.parent.parent=<repo root>. A legacy fallback for the split per-package
# venv layout (isolated per-package testing); the unified dev venv resolves the
# engine as an interpreter sibling first (see resolve_executable).
_PIPELINE_VENV_BIN = Path(__file__).resolve().parent.parent.parent / "pipeline" / ".venv" / "bin"


class PipelineSubprocessError(RuntimeError):
    """Raised when the `artalized-engine run` subprocess exits non-zero."""

    def __init__(self, exit_code: int, stderr: str) -> None:
        super().__init__(f"artalized-engine run subprocess exited {exit_code}: {stderr.strip()}")
        self.exit_code = exit_code
        self.stderr = stderr


class ExecutableResolutionError(PipelineConfigError):
    """Raised when the `artalized` CLI cannot be resolved from any source.

    A :class:`PipelineConfigError` subclass so the runner classifies it as a
    fatal configuration problem (no retry) and stamps an actionable
    ``runs.failure_reason`` that names the missing executable and the
    remediation — distinct from the generic ``subprocess_died`` reason a
    vanished-but-resolved subprocess produces (REQ-SERVER-017 AC-003).
    """

    def __init__(self, name: str, searched: list[str]) -> None:
        self.name = name
        self.searched = list(searched)
        searched_summary = "; ".join(searched)
        super().__init__(
            f"artalized-engine CLI '{name}' could not be resolved. Searched: "
            f"{searched_summary}. Remediation: wire the unified dev venv "
            f"(scripts/dev-setup.sh) so '{name}' installs alongside the running "
            f"interpreter, set ${_ENV_VAR} to its path (e.g. "
            f"/path/to/.venv/bin/{name}), pass executable=, or put its bin/ on PATH."
        )


def resolve_executable(executable: str = "artalized-engine") -> str:
    """Resolve the `artalized-engine` CLI to an invocable path.

    Resolution order — deterministic sources first, ambient ``PATH`` last:

    1. ``executable`` itself, when it already points at an existing file: an
       explicit, caller-configured absolute/relative path (the ``executable=``
       kwarg or a test's fake CLI).
    2. The ``ARTALIZED_CLI`` environment variable, when set: the explicit,
       configurable production source. A set-but-missing override fails
       resolution rather than being silently ignored.
    3. A sibling of the running interpreter (``<sys.executable dir>/<name>``):
       the unified per-worktree dev venv, where the server and engine share one
       ``bin/`` — so a server launched from the activated venv resolves the
       worktree's ``artalized-engine`` with no PATH prepend.
    4. The colocated pipeline venv ``pipeline/.venv/bin/<name>`` discovered
       relative to this package: a legacy fallback for the split per-package
       venv layout used by isolated per-package testing.
    5. A ``PATH`` lookup via :func:`shutil.which` (ambient, last resort).

    Raises:
        ExecutableResolutionError: when no source resolves.
    """
    name = Path(executable).name

    # 1. Explicit, caller-configured existing path.
    if Path(executable).is_file():
        return str(executable)

    searched: list[str] = []

    # 2. ARTALIZED_CLI environment override.
    env_override = os.environ.get(_ENV_VAR)
    if env_override:
        if Path(env_override).is_file():
            return env_override
        searched.append(f"${_ENV_VAR}={env_override} (not a file)")

    # 3. Sibling of the running interpreter (unified per-worktree dev venv).
    sibling = Path(sys.executable).parent / name
    if sibling.is_file():
        return str(sibling)
    searched.append(str(sibling))

    # 4. Colocated pipeline venv (legacy split per-package venv layout).
    venv_candidate = _PIPELINE_VENV_BIN / name
    if venv_candidate.is_file():
        return str(venv_candidate)
    searched.append(str(venv_candidate))

    # 5. PATH lookup (ambient, last resort).
    on_path = shutil.which(name)
    if on_path:
        return on_path
    searched.append(f"PATH lookup of '{name}'")

    raise ExecutableResolutionError(name, searched)


def _subprocess_env(sandbox_mode: str | None) -> dict[str, str]:
    """Return the engine subprocess's environment: this process's, plus the sandbox mode.

    An explicit environment rather than inheritance. Sandbox enforcement used to
    reach the engine only because ``__main__`` mutated process-global
    ``os.environ`` and this function happened to pass no ``env=`` -- an
    invisible coupling that adding an ``env=`` for any other reason would have
    silently broken, with no test failing. Building the child's environment here
    makes the mode an argument of spawning the child, so it cannot be dropped
    without changing this function.

    A caller-supplied *sandbox_mode* wins over an inherited one: it is the
    resolved decision (ambient override, else the persisted dev.json default),
    already reconciled against the ambient value by ``resolve_dev_config``.

    The engine receives this full environment on purpose: it needs its own
    configuration, including the sandbox mode. The engine owns the filtering of
    what a node's shell sees; see ``SandboxPolicy.unconfined_env``.
    """
    env = dict(os.environ)
    if sandbox_mode is not None:
        env[SANDBOX_MODE_ENV_VAR] = sandbox_mode
    return env


def subprocess_pipeline_fn(
    pipeline_id: str,
    workspace_path: str,
    pipeline_config: str,
    *,
    run_id: str | None = None,
    db_path: Path | None = None,
    executable: str = "artalized-engine",
    binding_profile: str | None = None,
    exec_cwd: str | None = None,
    process_registry: RunProcessRegistry | None = None,
    sandbox_mode: str | None = None,
    replay_command: list[str] | None = None,
) -> None:
    """Invoke `artalized-engine run <yaml> [--run-id <id>] [--db <db>]` as a subprocess.

    Blocks until the subprocess exits. Raises :class:`PipelineSubprocessError`
    on non-zero exit so the server's runner classifies it as a transient
    failure (eligible for retry under the runner's existing logic).

    Before building the command, the ``artalized`` CLI is resolved via
    :func:`resolve_executable`, whose order is — deterministic sources first,
    ambient ``PATH`` last:

    1. ``executable`` itself when it is an existing file (caller-configured).
    2. The ``ARTALIZED_CLI`` environment variable (configurable source).
    3. The colocated ``pipeline/.venv/bin/artalized`` (dev split-venv layout).
    4. A sibling of the running interpreter (single-venv install).
    5. A ``PATH`` lookup via :func:`shutil.which`.

    When no source resolves, :class:`ExecutableResolutionError` (a
    :class:`PipelineConfigError`) is raised so the runner records an actionable
    ``runs.failure_reason`` and skips retry — distinct from ``subprocess_died``.

    Args:
        pipeline_id: Unused at the CLI level (the YAML carries the canonical
            pipeline id); accepted to satisfy the callable signature the
            server's runner expects.
        workspace_path: Absolute path to the workspace root containing
            ``.artalized/`` and the pipeline YAML.
        pipeline_config: Workspace-relative path to the pipeline YAML.
        run_id: Pre-created run id from the server's trigger handler. When
            supplied, the CLI skips ``activate_start_node`` and executes the
            DAG against this run id, so the server retains authority over
            the run row's terminal transition.
        db_path: Optional override for the identity DB path. When omitted
            the CLI uses its default (``~/.artalized/state.db`` since
            REQ-SERVER-016 unified the path).
        executable: The ``artalized-engine`` CLI to resolve. Defaults to the bare
            name ``"artalized-engine"``, which triggers env/colocated/sibling/PATH
            resolution; tests or non-standard deployments can pass an explicit
            existing path to bypass discovery.
        exec_cwd: The caller's invocation worktree, forwarded as ``--exec-cwd``
            so each node executes there while ``--workspace`` stays the
            definition root. ``None`` omits the flag and the engine defaults the
            execution cwd to the workspace path.
        process_registry: Optional :class:`RunProcessRegistry` the spawned
            child is registered with (keyed by ``run_id``) so the server's
            ``runs.cancel`` handler can terminate it (bug-002). Registered on
            spawn and unregistered once the child exits; without it the run is
            still executed but cannot be force-cancelled mid-flight.
        sandbox_mode: The extension-confinement mode the engine subprocess must
            run under, passed to it as ``ARTALIZED_SANDBOX`` in an explicitly
            built environment. Threaded through the signature rather than left
            to inheritance from this process's ``os.environ``: sandbox
            enforcement is a property of the child this function spawns, so it
            belongs in the contract of spawning it. ``None`` sets nothing and
            leaves the engine to its own default (``enforced``) or to whatever
            the ambient environment already carries.
        replay_command: The argv of a node-replay worker the server built with
            `build_replay_worker_command` (REQ-PIPELINE-108). When given, that
            worker is spawned in place of `artalized-engine run`, so a replay run
            is tracked, cancelled and failed exactly like a pipeline run; the
            pipeline arguments above are then unused.
    """
    if replay_command is not None:
        cmd = _with_config_root_args(replay_command, workspace_path)
    else:
        cmd = _run_command(
            resolve_executable(executable),
            workspace_path,
            pipeline_config,
            run_id=run_id,
            db_path=db_path,
            binding_profile=binding_profile,
            exec_cwd=exec_cwd,
        )
    _run_tracked_subprocess(cmd, run_id, process_registry, sandbox_mode)


def _with_config_root_args(replay_command: list[str], workspace_path: str) -> list[str]:
    """Insert the global `--config-root` flag before the worker's subcommand.

    The flag is global, so it goes between the module and the `replay`
    subcommand of `python -m artalized_pipeline.cli replay ...`.
    """
    subcommand_index = replay_command.index("replay")
    return [
        *replay_command[:subcommand_index],
        *engine_config_root_args(workspace_path),
        *replay_command[subcommand_index:],
    ]


def _run_command(
    resolved_executable: str,
    workspace_path: str,
    pipeline_config: str,
    *,
    run_id: str | None,
    db_path: Path | None,
    binding_profile: str | None,
    exec_cwd: str | None,
) -> list[str]:
    """Build the `artalized-engine run` argv for one pipeline run."""
    # `pipeline_config` is a registration row's pack address or workspace-relative
    # path (see `pipeline_yaml_path`). Resolving it through the pack layers here
    # -- authored, then fetched, then the platform source for a first-party pack
    # -- is what lets a first-party pack's pipeline actually run from a workspace
    # that never installed it, matching how `_reconcile_pack_pipelines` and the
    # `pipeline.read` handler already resolve the same value.
    # A run starts on the key of its inputs' content: the engine pins a generated pack's
    # own pipeline to the key directory this path sits in, so the key is never the
    # remembered one a listing may serve.
    with run_start_resolution_scope():
        yaml_path = pipeline_yaml_path(workspace_path, pipeline_config)
    # --workspace is required: the CLI's default (pipeline_path.parent) lands
    # inside .artalized/pipelines/ and doubles the .artalized/ segment when
    # resolving prefab and nested-pipeline lookups.
    cmd: list[str] = [
        resolved_executable,
        *engine_config_root_args(workspace_path),
        "run",
        str(yaml_path),
        "--workspace",
        str(workspace_path),
    ]
    if db_path is not None:
        cmd.extend(["--db", str(db_path)])
    if run_id is not None:
        cmd.extend(["--run-id", run_id])
    if binding_profile is not None:
        cmd.extend(["--binding-profile", binding_profile])
    # REQ-CLI-018 AC-004: --exec-cwd sets each node's execution directory to the
    # caller's worktree while --workspace stays the authoritative definition
    # root. Omitted when the run carries no invocation context, leaving the
    # engine to default the execution cwd to --workspace.
    if exec_cwd is not None:
        cmd.extend(["--exec-cwd", exec_cwd])
    return cmd


def _run_tracked_subprocess(
    cmd: list[str],
    run_id: str | None,
    process_registry: RunProcessRegistry | None,
    sandbox_mode: str | None,
) -> None:
    """Spawn *cmd*, wait for it, and raise `PipelineSubprocessError` on a non-zero exit."""
    # Spawn via Popen (rather than subprocess.run) so the live child is
    # registered for the duration of the run: runs.cancel terminates the
    # tracked process so no orphaned engine keeps polling and minting pending
    # HITL items after cancel (bug-002). The registration is tracked only when
    # a run_id and registry are both supplied.
    track = process_registry is not None and run_id is not None
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=_subprocess_env(sandbox_mode),
    )
    if track:
        process_registry.register(run_id, process)
    try:
        _stdout, stderr = process.communicate()
    finally:
        if track:
            process_registry.unregister(run_id)
    if process.returncode != 0:
        raise PipelineSubprocessError(process.returncode, stderr)
