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

"""Generated packs: content key, per-key store, sandboxed generation and atomic publish.

A generating extension (see `pack_generator`) produces a pack from the workspace's own
inputs. This module owns everything between the declaration and a resolvable pack
directory:

* the content key (computed in `generation_key`, which also holds the remembered key and
  the request scope), a digest over the declared inputs, the resolved settings, the
  generator's own files and the authoring module version;
* the store, `<config root>/packs-generated/<pack>/<key>/`, shared by every worktree that
  shares the config root, so two inputs never overwrite one another;
* generation, which runs the declared command through the extension sandbox with a
  staging directory as the sandbox workspace;
* validation of the staged output with the engine's startup validation;
* publication, an atomic rename guarded by a per-key file lock so concurrent callers
  generate a key once and never observe a partial directory.

Absolute paths never enter the key, so two worktrees holding equal content get equal keys.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import time
import uuid
from collections.abc import Iterable
from dataclasses import replace
from pathlib import Path

import artalized_pipeline

from .config_root import config_root
from .engine import PipelineStartupError, validate_pipeline_startup
from .engine_config import load_sandbox_settings

# The key lives in `generation_key`; the public names stay importable from here, where
# callers have always found them.
from .generation_key import (
    DigestEntry as DigestEntry,
)
from .generation_key import (
    collect_digest_set as collect_digest_set,
)
from .generation_key import (
    compute_generation_key as compute_generation_key,
)
from .generation_key import (
    declared_input_files as declared_input_files,
)
from .generation_key import (
    generation_key_scope as generation_key_scope,
)
from .generation_key import (
    remembered_generation_key as remembered_generation_key,
)
from .generation_key import (
    runtime_path_digest as runtime_path_digest,
)
from .generation_key import (
    runtime_path_digests as runtime_path_digests,
)
from .history_config import load_history_settings_or_defaults
from .host_file_lock import exclusive_file_lock
from .pack_generator import (
    MANIFEST_FILENAME,
    OUTPUT_PLACEHOLDER,
    GeneratorOwner,
    generator_setting,
)
from .pack_resolution import (
    GENERATED_PACK_NAMESPACE_SEGMENTS,
    GENERATED_RUN_MARKER_DIRECTORY,
    staged_pack_scope,
)
from .platform_features import missing_features, unsupported_features_message
from .sandbox import SandboxError, SandboxPolicy, run_extension

# The ceiling for one generation. The reference proof run of a large generator took about
# 40 s; ten minutes leaves an order of magnitude of headroom while still bounding a runaway.
GENERATION_WALL_CLOCK_SECONDS = 600

PYTHON_GRANT_NAME = "artalized-generator-python"
GENERATOR_WORKSPACE_ENV_VAR = "ARTALIZED_GENERATOR_WORKSPACE"
GENERATOR_OUTPUT_ENV_VAR = "ARTALIZED_GENERATOR_OUTPUT"
GENERATOR_SETTINGS_ENV_VAR = "ARTALIZED_GENERATOR_SETTINGS"

_STDERR_TAIL_LINES = 20
_SECONDS_PER_DAY = 86400
_STAGING_PREFIX = ".staging-"
_LOCK_PREFIX = ".lock-"


class GenerationError(Exception):
    """Raised when a generated pack cannot be produced for the workspace.

    The message names the extension and carries the generator's reason, so a refused
    run or a packs listing can show why without a second lookup.
    """

    def __init__(self, pack: str, extension: str, reason: str) -> None:
        super().__init__(
            f"Generated pack '{pack}' could not be produced by the extension "
            f"'{extension}': {reason}"
        )
        self.pack = pack
        self.extension = extension
        self.reason = reason


def generated_pack_store(workspace_root: Path) -> Path:
    """Return the store directory holding every generated pack of the workspace."""
    return config_root(workspace_root).joinpath(*GENERATED_PACK_NAMESPACE_SEGMENTS)


def generated_pack_directory(workspace_root: Path, pack_name: str, key: str) -> Path:
    """Return where the pack *pack_name* generated for *key* is published."""
    return generated_pack_store(workspace_root) / pack_name / key


def write_run_marker(workspace_root: Path, pack_name: str, key: str, run_id: str) -> Path:
    """Mark the key directory as in use by *run_id* and return the marker path.

    The marker is an empty file under `.refs/`, a directory the resolver never serves and
    validation, the key and byte comparisons ignore. Retention reads the markers to know
    which keys a run still pins.
    """
    key_directory = generated_pack_directory(workspace_root, pack_name, key)
    marker_directory = key_directory / GENERATED_RUN_MARKER_DIRECTORY
    marker_directory.mkdir(parents=True, exist_ok=True)
    marker = marker_directory / run_id
    marker.touch()
    return marker


def _settings_payload(workspace_root: Path, owner: GeneratorOwner) -> str:
    """The declared settings' resolved values as JSON, so the generator reads no config file."""
    values = {
        name: generator_setting(workspace_root, owner, name)
        for name in owner.declaration.input_settings
    }
    return json.dumps(values, sort_keys=True)


def _launching_package_directory() -> Path:
    """The directory of the `artalized_pipeline` this process imported."""
    return Path(artalized_pipeline.__file__).resolve().parent


def _interpreter_grants() -> list[Path]:
    """Read-only roots the platform's own environment needs inside the sandbox.

    The generator runs in the platform's own environment so `artalized_pipeline.authoring`
    imports exactly the engine version that will run the result.
    """
    return [Path(sys.prefix), Path(sys.base_prefix), _launching_package_directory()]


def _interpreter_wrapper(staging: Path) -> Path:
    """Write the one-line launcher that lets the sandbox reach the platform interpreter.

    A venv's `bin/python` is typically a symlink through an alias directory outside the
    venv, which a plain read grant cannot make resolvable inside the sandbox. Granting a
    launcher whose shebang names the interpreter routes it through the sandbox's venv and
    toolchain handling, the same path every granted executable takes.
    """
    wrapper = staging / "bin" / PYTHON_GRANT_NAME
    wrapper.parent.mkdir()
    wrapper.write_text(
        f"#!{sys.executable}\nimport os, sys\nos.execv(sys.executable, [sys.executable, *sys.argv[1:]])\n"
    )
    wrapper.chmod(0o755)
    return wrapper


def _generation_command(owner: GeneratorOwner, output: Path, program: str) -> list[str]:
    """Return the declared command with `{output}` filled in and `python` resolved to *program*."""
    command = [
        argument.replace(OUTPUT_PLACEHOLDER, str(output)) for argument in owner.declaration.command
    ]
    if command[0] == "python":
        command[0] = program
    return command


def _generation_policy(
    workspace_root: Path,
    owner: GeneratorOwner,
    staging: Path,
    output: Path,
    executables: dict[str, Path],
) -> SandboxPolicy:
    """Return the confinement the generator runs under.

    The output directory is the sandbox workspace. Only the declared input files, the
    extension's own directory and the interpreter are readable, there is no network and
    the environment holds nothing but the three generator variables, the bytecode switch
    and `PYTHONPATH`, which names the directory of the `artalized_pipeline` this process
    imported. That package is the one directory the sandbox grants, and the venv's editable
    install can name a different copy (a sibling worktree's), which the generator could then
    neither read nor, unconfined, tell apart; the import path makes the launched engine win
    on the sandboxed and the unconfined path alike.
    """
    settings = load_sandbox_settings(workspace_root)
    home = staging / "home"
    home.mkdir()
    environment = {
        GENERATOR_WORKSPACE_ENV_VAR: str(workspace_root.resolve()),
        GENERATOR_OUTPUT_ENV_VAR: str(output),
        GENERATOR_SETTINGS_ENV_VAR: _settings_payload(workspace_root, owner),
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": str(_launching_package_directory().parent),
    }
    return SandboxPolicy.for_execution(
        output,
        owner.pack_root,
        home_dir=home,
        readable_paths=[
            *declared_input_files(workspace_root, owner),
            owner.pack_root,
            *_interpreter_grants(),
        ],
        executables=executables,
        network=False,
        env=environment,
        limits=replace(settings.limits, wall_clock_seconds=GENERATION_WALL_CLOCK_SECONDS),
    )


def _stderr_tail(text: str) -> str:
    lines = text.strip().splitlines()
    return "\n".join(lines[-_STDERR_TAIL_LINES:])


def _run_generator(
    workspace_root: Path, owner: GeneratorOwner, staging: Path, output: Path
) -> None:
    pack, extension = owner.declaration.pack, owner.extension
    enforced = load_sandbox_settings(workspace_root).enforced
    if enforced:
        executables = {PYTHON_GRANT_NAME: _interpreter_wrapper(staging)}
        program = PYTHON_GRANT_NAME
    else:
        executables = {}
        program = sys.executable
    policy = _generation_policy(workspace_root, owner, staging, output, executables)
    try:
        completed = run_extension(
            _generation_command(owner, output, program), policy, enforced=enforced
        )
    except SandboxError as error:
        raise GenerationError(pack, extension, str(error)) from error
    if completed.returncode != 0:
        detail = _stderr_tail(completed.stderr or completed.stdout or "")
        reason = detail or f"the generator exited {completed.returncode} without output"
        raise GenerationError(pack, extension, reason)


def validate_generated_output(workspace_root: Path, pack_name: str, staged_root: Path) -> list[str]:
    """Return every reason the staged pack must not be published; empty when it may be.

    The staged directory resolves as *pack_name* while each of its pipelines passes the
    startup validation the engine applies to any pipeline, so a generated pipeline is held
    to exactly the standard a shipped one is.
    """
    errors = _manifest_problems(pack_name, staged_root)
    with staged_pack_scope(pack_name, staged_root):
        for pipeline_path in sorted((staged_root / "pipelines").glob("*.yaml")):
            try:
                validate_pipeline_startup(workspace_root, pipeline_path)
            except PipelineStartupError as error:
                errors.append(f"{pipeline_path.name}: {error}")
    return errors


def _manifest_problems(pack_name: str, staged_root: Path) -> list[str]:
    manifest_path = staged_root / MANIFEST_FILENAME
    if not manifest_path.is_file():
        return [f"the generated pack has no {MANIFEST_FILENAME}"]
    try:
        manifest = json.loads(manifest_path.read_text())
    except ValueError as error:
        return [f"{MANIFEST_FILENAME} is not valid JSON: {error}"]
    declared = manifest.get("name") if isinstance(manifest, dict) else None
    if declared != pack_name:
        return [f"{MANIFEST_FILENAME} names the pack {declared!r}, expected {pack_name!r}"]
    return []


def _generate_and_publish(
    workspace_root: Path, owner: GeneratorOwner, key: str, key_directory: Path
) -> None:
    declaration = owner.declaration
    missing = missing_features(declaration.requires)
    if missing:
        raise GenerationError(
            declaration.pack,
            owner.extension,
            unsupported_features_message(f"Extension '{owner.extension}'", missing),
        )
    pack_store = key_directory.parent
    staging = pack_store / f"{_STAGING_PREFIX}{key}-{uuid.uuid4().hex}"
    output = staging / "output"
    output.mkdir(parents=True)
    try:
        _run_generator(workspace_root, owner, staging, output)
        problems = validate_generated_output(workspace_root, owner.declaration.pack, output)
        if problems:
            joined = "; ".join(problems)
            raise GenerationError(owner.declaration.pack, owner.extension, joined)
        os.rename(output, key_directory)
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def ensure_generated_pack(
    workspace_root: Path, owner: GeneratorOwner, key: str | None = None
) -> Path:
    """Return the published directory of the generated pack, generating it when absent.

    Without a *key* the directory is the one of the remembered key
    (:func:`remembered_generation_key`): a size and modification-time fingerprint guards it, so
    a rewrite that keeps both is served from the previous generation until the next visible
    change. A caller that starts a run passes the key it computed from file contents.

    Concurrent callers for one key serialize on a per-key lock; the one that finds the
    key directory present after acquiring it reuses the result, so the generator runs
    once. The directory appears only by an atomic rename of a validated staging tree.

    Raises:
        GenerationError: Naming the extension, when the generator fails, exceeds its
            ceiling or produces output that does not validate.
    """
    resolved_key = key if key is not None else remembered_generation_key(workspace_root, owner)
    key_directory = generated_pack_directory(workspace_root, owner.declaration.pack, resolved_key)
    if key_directory.is_dir():
        _touch_last_used(key_directory)
        return key_directory
    key_directory.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(_key_lock_path(key_directory)):
        if not key_directory.is_dir():
            _generate_and_publish(workspace_root, owner, resolved_key, key_directory)
    return key_directory


def _key_lock_path(key_directory: Path) -> Path:
    return key_directory.parent / f"{_LOCK_PREFIX}{key_directory.name}"


def _touch_last_used(key_directory: Path) -> None:
    """Refresh the last-used time so retention does not collect a key being handed out."""
    try:
        os.utime(key_directory)
    except OSError:
        pass


def _is_unused_since(path: Path, cutoff: float) -> bool:
    try:
        return path.stat().st_mtime < cutoff
    except OSError:
        return False


def _is_held_by_a_run(key_directory: Path) -> bool:
    markers = key_directory / GENERATED_RUN_MARKER_DIRECTORY
    return markers.is_dir() and any(markers.iterdir())


def _collect_key_directory(key_directory: Path, cutoff: float) -> bool:
    """Remove *key_directory* when no run marker holds it and it is unused since *cutoff*.

    The check repeats under the per-key lock, and the directory leaves its published name
    by one rename before it is deleted, so a concurrent generation or reader never sees
    a half-deleted key.
    """
    if _is_held_by_a_run(key_directory) or not _is_unused_since(key_directory, cutoff):
        return False
    removed = False
    with exclusive_file_lock(_key_lock_path(key_directory)):
        if (
            key_directory.is_dir()
            and not _is_held_by_a_run(key_directory)
            and _is_unused_since(key_directory, cutoff)
        ):
            doomed = (
                key_directory.parent / f"{_STAGING_PREFIX}{key_directory.name}-{uuid.uuid4().hex}"
            )
            os.rename(key_directory, doomed)
            shutil.rmtree(doomed, ignore_errors=True)
            removed = True
    return removed


def _collect_stale_entry(entry: Path, cutoff: float) -> None:
    """Remove a leftover staging directory, or the lock of a key that no longer exists."""
    if not _is_unused_since(entry, cutoff):
        return
    if entry.name.startswith(_STAGING_PREFIX):
        shutil.rmtree(entry, ignore_errors=True)
    elif entry.name.startswith(_LOCK_PREFIX):
        key_directory = entry.parent / entry.name[len(_LOCK_PREFIX) :]
        with exclusive_file_lock(entry):
            if not key_directory.exists():
                entry.unlink(missing_ok=True)


def _unused_cutoff(unused_days: int, now: float | None) -> float:
    current = now if now is not None else time.time()
    return current - unused_days * _SECONDS_PER_DAY


def collect_unused_generated_packs(
    store_root: Path, unused_days: int, now: float | None = None
) -> list[Path]:
    """Delete every generated key directory no run holds that went unused for *unused_days*.

    A key is deleted only when its `.refs/` holds no marker and its directory time, touched
    on every resolution, is older than the window. No state database is consulted: a marker
    leaves only through the run-removal path of the database that owns the run
    (:func:`forget_generated_packs_for_runs`), so a prune run from one worktree, or by a
    server with another database, never removes a key a run elsewhere still uses. Stale
    staging directories and locks of removed keys go too. A store that does not exist is
    left alone and never created.

    Returns the key directories removed.
    """
    if not store_root.is_dir():
        return []
    cutoff = _unused_cutoff(unused_days, now)
    removed: list[Path] = []
    for pack_directory in sorted(path for path in store_root.iterdir() if path.is_dir()):
        for entry in sorted(pack_directory.iterdir()):
            if entry.name.startswith((_STAGING_PREFIX, _LOCK_PREFIX)):
                _collect_stale_entry(entry, cutoff)
            elif entry.is_dir() and _collect_key_directory(entry, cutoff):
                removed.append(entry)
    return removed


def _delete_run_records(connection: sqlite3.Connection, run_id: str) -> list[tuple[str, str]]:
    """Delete the generated-pack rows of *run_id* and return the (pack, key) pairs they held."""
    try:
        rows = connection.execute(
            "SELECT pack, generation_key FROM run_generated_packs WHERE run_id = ?", (run_id,)
        ).fetchall()
        connection.execute("DELETE FROM run_generated_packs WHERE run_id = ?", (run_id,))
    except sqlite3.OperationalError:
        return []
    return [(row[0], row[1]) for row in rows]


def forget_generated_packs_for_runs(
    workspace_root: Path,
    connection: sqlite3.Connection,
    run_ids: Iterable[str],
    unused_days: int | None = None,
    now: float | None = None,
) -> list[Path]:
    """Release the generated packs of runs whose history is being removed.

    Deletes each run's `run_generated_packs` rows and its `.refs/<run_id>` markers, then
    removes every key directory that no marker holds any longer and that went unused for
    *unused_days* (default: the `generated_pack_unused_days` setting). Call it from every
    path that removes run history. The size-cap detail prune (`prune_to_cap`) keeps each
    run's aggregate rows, so the history stays and this function must not be called for it.

    Returns the key directories removed.
    """
    window = (
        unused_days
        if unused_days is not None
        else load_history_settings_or_defaults().generated_pack_unused_days
    )
    store = generated_pack_store(workspace_root)
    affected: set[tuple[str, str]] = set()
    for run_id in run_ids:
        for pack, key in _delete_run_records(connection, run_id):
            marker = store / pack / key / GENERATED_RUN_MARKER_DIRECTORY / run_id
            marker.unlink(missing_ok=True)
            affected.add((pack, key))
    connection.commit()
    cutoff = _unused_cutoff(window, now)
    removed: list[Path] = []
    for pack, key in sorted(affected):
        key_directory = store / pack / key
        if key_directory.is_dir() and _collect_key_directory(key_directory, cutoff):
            removed.append(key_directory)
    return removed
