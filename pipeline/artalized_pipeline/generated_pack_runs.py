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

"""Pin a run to the generated packs it starts with.

A run resolves a generated pack through one content key for its whole life, however the
workspace's inputs change meanwhile. This module owns the three moments that matter:

* a starting run generates every generated pack its pipeline tree reaches, before startup
  validation, so a nested reference to a generated pack validates and a broken generator
  refuses the run with the generator's reason;
* the keys and the runtime-path digests are recorded against the run id, and a marker is
  left in each key directory for retention;
* every later execution of the same run (resume, repair, replay) enters the scope from the
  record and never computes the workspace's current key.

A pipeline that reaches no generated pack, in a workspace with no generating extension,
never computes a key or touches the store.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import yaml

from .engine import PipelineStartupError
from .generated_pack_dispatch import generated_runtime_digest_scope
from .generated_packs import (
    GenerationError,
    compute_generation_key,
    ensure_generated_pack,
    generated_pack_directory,
    runtime_path_digests,
    write_run_marker,
)
from .pack_generator import GeneratorDeclarationError, GeneratorOwner, generating_extensions
from .pack_resolution import (
    PackResolutionError,
    current_generated_pack_keys,
    generated_pack_scope,
    pack_of_pipeline_path,
    resolve_pipeline_reference,
    split_pack_address,
)
from .state import GeneratedPackRecord, SQLiteStateStore


class GeneratedPackRunError(PipelineStartupError):
    """Raised when a run's generated packs cannot be produced; the run is refused.

    A startup refusal like any other, so every caller that refuses a run on a validation
    failure refuses this one the same way. The message is the generator's own, naming the
    extension and the reason.
    """


def pipeline_references(pipeline_path: Path) -> list[str]:
    """Return the pipelines the YAML at *pipeline_path* invokes, by node or watchdog repair.

    An unreadable or malformed file yields nothing: startup validation reports it.
    """
    try:
        document = yaml.safe_load(pipeline_path.read_text())
    except (OSError, yaml.YAMLError):
        return []
    references: list[str] = []
    _collect_references(document, references)
    return references


def _collect_references(value: object, references: list[str]) -> None:
    if isinstance(value, dict):
        target = value.get("pipeline")
        if isinstance(target, str) and target.strip() and value.get("type") == "pipeline":
            references.append(target.strip())
        watchdog = value.get("watchdog")
        if isinstance(watchdog, dict):
            repair = watchdog.get("pipeline")
            if isinstance(repair, str) and repair.strip():
                references.append(repair.strip())
        for child in value.values():
            _collect_references(child, references)
    elif isinstance(value, list):
        for child in value:
            _collect_references(child, references)


def _key_of_stored_pipeline(
    workspace_root: Path, owner: GeneratorOwner, pipeline_path: Path
) -> str | None:
    """The key directory a pipeline file inside the generated store sits in, or None."""
    pack_directory = generated_pack_directory(workspace_root, owner.declaration.pack, "-").parent
    try:
        relative = pipeline_path.resolve().relative_to(pack_directory.resolve())
    except (OSError, ValueError):
        return None
    return relative.parts[0] if relative.parts else None


class _RunPacks:
    """The generated packs one run entry pins, generating the ones not yet pinned."""

    def __init__(
        self,
        workspace_root: Path,
        owners: dict[str, GeneratorOwner],
        state: SQLiteStateStore | None,
        run_id: str | None,
        digest_root: Path,
        stack: ExitStack,
    ) -> None:
        self._workspace_root = workspace_root
        self._owners = owners
        self._state = state
        self._run_id = run_id
        self._digest_root = digest_root
        self._stack = stack

    def pin(self, pack: str, key: str) -> None:
        """Pin *pack* to *key* for the rest of the run and record it."""
        owner = self._owners[pack]
        digests = runtime_path_digests(self._digest_root, owner)
        self._stack.enter_context(generated_pack_scope({pack: key}))
        self._stack.enter_context(generated_runtime_digest_scope({pack: digests}))
        if self._run_id is None:
            return
        if self._state is not None:
            self._state.record_generated_pack(self._run_id, pack, owner.extension, key, digests)
        write_run_marker(self._workspace_root, pack, key, self._run_id)

    def generate_and_pin(self, pack: str) -> None:
        """Generate the current key of *pack* and pin it, unless the run already pins it."""
        if pack in current_generated_pack_keys():
            return
        owner = self._owners[pack]
        key = compute_generation_key(self._workspace_root, owner)
        ensure_generated_pack(self._workspace_root, owner, key)
        self.pin(pack, key)

    def pin_resolved(self, pack: str | None) -> None:
        """Pin a pack a bare reference resolved to, which resolution generated on demand."""
        if pack is not None and pack in self._owners:
            self.generate_and_pin(pack)

    def walk(self, pipeline_path: Path) -> None:
        """Pin every generated pack reachable from *pipeline_path* through nested references."""
        own_pack = pack_of_pipeline_path(self._workspace_root, pipeline_path)
        if own_pack in self._owners and own_pack not in current_generated_pack_keys():
            stored_key = _key_of_stored_pipeline(
                self._workspace_root, self._owners[own_pack], pipeline_path
            )
            if stored_key is not None:
                self.pin(own_pack, stored_key)
        visited: set[Path] = set()
        pending = [pipeline_path]
        while pending:
            current = pending.pop()
            if current.resolve() in visited:
                continue
            visited.add(current.resolve())
            for reference in pipeline_references(current):
                self._follow(reference, pending)

    def _follow(self, reference: str, pending: list[Path]) -> None:
        split = split_pack_address(reference)
        if split is not None and split[0] in self._owners:
            self.generate_and_pin(split[0])
        resolution = resolve_pipeline_reference(self._workspace_root, reference)
        if resolution is None:
            return
        self.pin_resolved(resolution.pack)
        pending.append(resolution.path)


def _recorded_packs(
    state: SQLiteStateStore | None, run_id: str | None
) -> dict[str, GeneratedPackRecord]:
    if state is None or run_id is None:
        return {}
    return state.generated_packs_for_run(run_id)


@contextmanager
def generated_packs_run_scope(
    workspace_root: Path,
    pipeline_path: Path,
    state: SQLiteStateStore | None,
    run_id: str | None,
    exec_root: Path | None = None,
) -> Iterator[None]:
    """Run the body with every generated pack the pipeline tree reaches pinned to a key.

    Packs the run recorded earlier (a resume, a repair, a nested run of the same run id)
    keep their recorded key and are never recomputed; packs the tree reaches that the run
    has not pinned are generated now and recorded.

    Raises:
        GeneratedPackRunError: When a generator fails, so the run is refused with its reason.
    """
    try:
        owners = generating_extensions(workspace_root)
    except GeneratorDeclarationError as error:
        raise GeneratedPackRunError(str(error)) from error
    if not owners:
        yield
        return
    with ExitStack() as stack:
        recorded = _recorded_packs(state, run_id)
        if recorded:
            stack.enter_context(
                generated_pack_scope(
                    {pack: record.generation_key for pack, record in recorded.items()}
                )
            )
            stack.enter_context(
                generated_runtime_digest_scope(
                    {pack: record.runtime_digests for pack, record in recorded.items()}
                )
            )
        run_packs = _RunPacks(
            workspace_root,
            owners,
            state,
            run_id,
            exec_root if exec_root is not None else workspace_root,
            stack,
        )
        try:
            run_packs.walk(pipeline_path)
        except (GenerationError, PackResolutionError) as error:
            raise GeneratedPackRunError(str(error)) from error
        yield


def recorded_generated_pack_keys(connection: sqlite3.Connection, run_id: str) -> dict[str, str]:
    """Read the keys *run_id* recorded from an open state database; empty when it has none."""
    try:
        rows = connection.execute(
            "SELECT pack, generation_key FROM run_generated_packs WHERE run_id = ?", (run_id,)
        ).fetchall()
    except sqlite3.OperationalError:
        return {}
    return {pack: key for pack, key in rows}


@contextmanager
def recorded_generated_pack_scope(connection: sqlite3.Connection, run_id: str) -> Iterator[None]:
    """Run the body resolving generated packs through the keys *run_id* recorded."""
    with generated_pack_scope(recorded_generated_pack_keys(connection, run_id)):
        yield
